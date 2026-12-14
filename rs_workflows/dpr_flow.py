# Copyright 2023-2026 Airbus, CS Group
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""DPR flow implementation"""

import asyncio
import datetime
import os
import re
import shutil
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

# import datetime
from os import path as osp
from pathlib import Path
from typing import cast
from urllib.parse import unquote, urlparse
from uuid import UUID

import anyio
from prefect import task
from pystac import Asset, Item

from rs_client.ogcapi.dpr_client import ClusterInfo, DprClient, DprProcessor
from rs_common import prefect_utils
from rs_workflows import catalog_flow
from rs_workflows.flow_utils import (
    DprProcessedItemMetadata,
    FlowEnv,
    FlowEnvArgs,
    FlowInputProduct,
)
from rs_workflows.payload_template import PayloadSchema
from rs_workflows.record_performance import record_performance_indicators
from rs_workflows.utils.prefect import get_logger
from rs_workflows.utils.utils import parse_logs
from rs_workflows.utils.zarr_utils import is_zarr_group, read_zarr_attributes

# Credentials in the URLs, e.g. the EarthDataHub API key in https://edh:<api-key>@api.earthdatahub.destine.eu/...
URL_CREDENTIALS = re.compile(r"""\b([a-zA-Z][a-zA-Z0-9+.-]*://)[^\s/@'"]+@""")

# Files of a Zarr store (v2 and v3) that contain the attributes of its groups and arrays
ZARR_METADATA_FILES = ("zarr.json", ".zattrs", ".zmetadata")

# EOPF STAC extension: the processors give URLs that don't exist (wrong domain or unpublished version).
# Only its v1.2.0 schema is published.
EOPF_STAC_EXTENSION_PREFIXES = (
    "https://stac-extensions.github.io/eopf/",
    "https://cs-si.github.io/eopf-stac-extension/",
)
EOPF_STAC_EXTENSION = "https://cs-si.github.io/eopf-stac-extension/v1.2.0/schema.json"

# Satellite STAC extension: its field sat:acquisition_station, copied from the input products, exists since v1.2.0
SAT_STAC_EXTENSION_PREFIX = "https://stac-extensions.github.io/sat/"
SAT_STAC_EXTENSION = "https://stac-extensions.github.io/sat/v1.2.0/schema.json"

# Maximum number of Zarr metadata files read or written at the same time
MAX_METADATA_WORKERS = 16


def s3_list(s3_prefix: str):
    """List all S3 objects under a prefix without downloading."""
    if not s3_prefix.lower().startswith("s3://"):
        raise ValueError(f"Not an S3 path, can't list its objects: {s3_prefix!r}")
    s3_bucket, prefix = prefect_utils.get_s3_bucket(s3_prefix)
    objects = s3_bucket._get_bucket_resource().objects  # pylint: disable=protected-access

    return [f"s3://{s3_bucket.bucket_name}/{obj.key}" for obj in objects.filter(Prefix=prefix.rstrip("/") + "/")]


def remove_url_credentials(text: str) -> str:
    """Remove the credentials of the URLs of a text, e.g. https://<user>:<password>@<host>/... -> https://<host>/..."""
    return URL_CREDENTIALS.sub(r"\1", text)


def remove_credentials_from_zarr_metadata(files: list[str]) -> list[str]:
    """
    Remove the credentials of the URLs written by the processor in the metadata of the Zarr products, and return
    the metadata files that were modified.

    The processors write the paths of their inputs and ADFs in the attributes of their products, e.g. in the
    processing_history of the S1 ARD products, including the EarthDataHub API key of the DEM URL. The products are
    readable by the users of their collection, who must not read these credentials.

    Args:
        files: S3 URIs of the files of the Zarr products: only their metadata files are read.
    """

    def clean(uri: str) -> str | None:
        """Remove the credentials of a metadata file, return its URI if it was modified."""
        s3_bucket, key = prefect_utils.get_s3_bucket(uri)
        # The Prefect block runs its synchronous implementation in the threads of the executor
        data = cast(bytes, s3_bucket.read_path(key, _sync=True))  # type: ignore[call-arg]
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            return None
        cleaned = remove_url_credentials(text)
        if cleaned == text:
            return None
        s3_bucket.write_path(key, cleaned.encode("utf-8"), _sync=True)  # type: ignore[call-arg]
        return uri

    metadata_files = [file for file in files if file.rstrip("/").rsplit("/", 1)[-1] in ZARR_METADATA_FILES]
    if not metadata_files:
        return []
    with ThreadPoolExecutor(max_workers=min(MAX_METADATA_WORKERS, len(metadata_files))) as executor:
        return [uri for uri in executor.map(clean, metadata_files) if uri]


def get_stac_extensions(eopf_feature: dict) -> list[str]:
    """
    Return the STAC extensions of the item generated by a processor, with the published URL of the EOPF extension,
    and the version of the Satellite extension that defines sat:acquisition_station if the item has this field.
    """
    has_acquisition_station = "sat:acquisition_station" in (eopf_feature.get("properties") or {})
    extensions: list[str] = []
    for extension in eopf_feature.get("stac_extensions") or []:
        if not isinstance(extension, str):
            continue
        if extension.startswith(EOPF_STAC_EXTENSION_PREFIXES):
            extension = EOPF_STAC_EXTENSION
        elif has_acquisition_station and extension.startswith(SAT_STAC_EXTENSION_PREFIX):
            extension = SAT_STAC_EXTENSION
        if extension not in extensions:
            extensions.append(extension)
    if has_acquisition_station and SAT_STAC_EXTENSION not in extensions:
        extensions.append(SAT_STAC_EXTENSION)
    return extensions


def build_sub_product_assets(eopf_feature: dict, zarr_location: str, files: list[str]) -> dict[str, Asset]:
    """
    Return the assets of the sub-products of a Zarr product, given by the processor in its stac_discovery attributes,
    e.g. the MGRS tiles of a S1 ARD NRB product.

    Their hrefs are relative to the Zarr product: they are resolved in it. The assets that are not in the Zarr
    product, or that are not in the files written by the processor, are ignored: the catalog rejects an item whose
    assets don't exist.

    Args:
        eopf_feature: stac_discovery attributes of the Zarr product.
        zarr_location: Zarr product store.
        files: Files written by the processor.
    """
    zarr_location = zarr_location.rstrip("/")
    assets: dict[str, Asset] = {}
    for name, asset in (eopf_feature.get("assets") or {}).items():
        if not isinstance(asset, dict) or not isinstance(href := asset.get("href"), str):
            continue
        relative = href.strip()
        if urlparse(relative).scheme or relative.startswith("/"):
            continue
        relative = relative.removeprefix("./").strip("/")
        if not relative or relative == "." or relative.startswith("../"):
            continue
        resolved = f"{zarr_location}/{relative}"
        if not any(file == resolved or file.startswith(resolved + "/") for file in files):
            continue
        extra_fields = {
            key: value for key, value in asset.items() if key not in ("href", "type", "title", "roles", "description")
        }
        assets[name] = Asset(
            href=resolved,
            title=asset.get("title") or name,
            description=asset.get("description"),
            media_type=asset.get("type") or "application/vnd+zarr",
            roles=asset.get("roles") or ["data"],
            extra_fields=extra_fields or None,
        )
    return assets


def find_zarr_zip(zarr_location: str) -> str | None:
    """Return the S3 path of the ``<PRODUCT_NAME>.zarr.zip`` stored next to a Zarr product, if it exists.

    Args:
        zarr_location: S3 URI of the Zarr product store.

    Returns:
        The S3 path of the zip file, or None if the zip is not present.
    """
    zip_s3_path = zarr_location.rstrip("/") + ".zip"
    if not zip_s3_path.endswith(".zarr.zip"):
        return None

    s3_bucket, key = prefect_utils.get_s3_bucket(zip_s3_path)
    objects = s3_bucket._get_bucket_resource().objects  # pylint: disable=protected-access
    if any(obj.key == key for obj in objects.filter(Prefix=key)):
        return zip_s3_path
    return None


def find_zarr_stores(files: list[str], base_path: str) -> list[tuple[str, str]]:
    """Find the Zarr product stores located in an output product path.

    The candidate store directories are derived from the listed file URIs, and the
    zarr library is used to identify which of them are Zarr groups, whatever their
    Zarr format (see ``rs_workflows.utils.zarr_utils.is_zarr_group``). The supported
    layouts are:
    base_path (the output path is itself the product store)
    base_path/product_name
    base_path/products/product_name

    Args:
        files: List of file URIs found under the base path.
        base_path: The base directory URI of the output products.

    Returns:
        A list of tuples, where each tuple contains:
            - product_name (str): The name of the product store directory.
            - store_uri (str): The URI of the Zarr product store.

        If ``base_path`` is itself a Zarr group, it is the only returned product,
        and its nested groups are ignored. Nested groups of the product stores are
        never returned either.

    Example:
        >>> files = [
        ...     "/data/products/product_a/zarr.json",
        ...     "/data/products/product_b/.zgroup",
        ...     "/data/products/product_c/subdir/file.txt"
        ... ]
        >>> find_zarr_stores(files, "/data/products")
        [('product_a', '/data/products/product_a'),
         ('product_b', '/data/products/product_b')]
    """
    normalized_base_path = base_path.rstrip("/")
    if is_zarr_group(normalized_base_path):
        return [(normalized_base_path.rsplit("/", maxsplit=1)[-1], normalized_base_path)]

    # Use a dict to keep the listing order without duplicates. key=store URI, value=product name
    candidates: dict[str, str] = {}
    for file in files:
        if not file.startswith(normalized_base_path + "/"):
            continue

        rest = file[len(normalized_base_path) :].lstrip("/")  # noqa: E203
        parts = rest.split("/")

        # 1: base_path/product
        if len(parts) >= 2:
            candidates.setdefault(f"{normalized_base_path}/{parts[0]}", parts[0])

        # 2: base_path/products/product
        if len(parts) >= 3 and parts[0] == "products":
            candidates.setdefault(f"{normalized_base_path}/products/{parts[1]}", parts[1])

    return [(product_name, store_uri) for store_uri, product_name in candidates.items() if is_zarr_group(store_uri)]


def create_stac_item(
    eopf_origin_datetime,
    eopf_feature,
    s3_data_location,
    product_name: str,
    dpr_processor: str,
    zarr_zip_href: str | None = None,
    item_id: str | None = None,
    sub_product_assets: dict[str, Asset] | None = None,
) -> Item:
    """
    Create a list of STAC Items from EOPF features and processing payload metadata.

    This function builds STAC Items compliant with EOPF constraints by:
    - Injecting EOPF-specific properties into each feature
    - Attaching output product assets
    - Propagating origin datetimes from input products

    Args:
        eopf_features (list[dict]): List of GeoJSON-like feature dictionaries.
        s3_data_location (str): Base S3 path where output products are stored.
        product_name (str): Product name
        dpr_processor (str): DPR processor name
        zarr_zip_href (str | None): S3 path of the associated .zarr.zip product, if any.
            When set, an additional asset is added to the item.
        item_id (str | None): ID of the item. Default: the product name.
        sub_product_assets (dict[str, Asset] | None): Assets of the sub-products of the Zarr product, added after
            its main asset, see build_sub_product_assets.

    Returns:
        list[Item]: List of constructed STAC Item objects.
    """

    def build_item(
        feature_dict: dict,
        eopf_origin_datetimes,
        product_name,
        dpr_processor: str,
        assets: dict[str, Asset],
    ) -> Item:
        """
        Build a STAC Item from a feature dictionary.

        This function mutates the feature dictionary by injecting mandatory
        EOPF and STAC properties before constructing the Item.

        Args:
            feature_dict (dict): GeoJSON-like feature dictionary.
            eopf_origin_datetimes (str | list[str]): Origin datetime(s) derived
                from input EOPF products.

        Returns:
            Item: A STAC Item populated with geometry, properties, and extensions.
        """
        if eopf_origin_datetimes:
            feature_dict["properties"]["eopf:origin_datetime"] = eopf_origin_datetimes

        # C1.2 Ensure that all EOPF items have stac_version property set to "1.1.0"
        feature_dict["properties"]["stac_version"] = "1.1.0"

        # C1.3 Keep the stac_extensions of the item generated by the processor (PRIP ICD §3.3.4). The catalog adds
        # its own extensions, and doesn't validate the items against the schemas of their extensions.
        stac_extensions = get_stac_extensions(feature_dict)

        # tempfix for OL2 with 'datetime': null in the feature_dict, we set it to the 'created' property if available
        if feature_dict["properties"].get("datetime") is None:
            feature_dict["properties"]["datetime"] = feature_dict["properties"]["created"]

        # Creation time is optional, but an empty value is invalid STAC metadata.
        created = feature_dict["properties"].get("created")
        if created is None or (isinstance(created, str) and not created.strip()):
            feature_dict["properties"].pop("created", None)

        # STAC 1.1 allows bands on assets, but forbids them in Item properties.
        if dpr_processor in (DprProcessor.S3L1OLCI.value, DprProcessor.S3L2OLCI.value):
            bands = feature_dict["properties"].pop("bands", None)
            if bands is not None:
                assets[product_name].extra_fields["bands"] = bands

        return Item(
            id=item_id or product_name,
            geometry=feature_dict.get("geometry"),
            bbox=feature_dict.get("bbox"),
            datetime=datetime.datetime.fromisoformat(feature_dict["properties"]["datetime"]),
            properties=feature_dict["properties"],
            stac_extensions=stac_extensions,
            assets=assets,
        )

    def build_asset(path: str, product_name: str) -> Asset:
        """
        Build a STAC Asset representing a Zarr output product.

        Args:
            path (str): Full path or URL to the asset.
            title (str): Human-readable asset title.

        Returns:
            Asset: A STAC Asset configured for EOPF output products.
        """
        return Asset(
            href=path,
            title=product_name,
            media_type="application/vnd+zarr",
            roles=["data", "metadata"],
            # TODO: The story RSPY-280 is implemented in the catalog to fill the auth:ref field
            # extra_fields={
            #     "auth:ref": "should be filled thanks to story RSPY-280",
            # },
        )

    assets = {product_name: build_asset(s3_data_location, product_name)}
    if zarr_zip_href:
        assets[f"{product_name}.zip"] = Asset(
            href=zarr_zip_href,
            title=f"{product_name}.zip",
            media_type="application/zip",
            roles=["data"],
        )
    for name, asset in (sub_product_assets or {}).items():
        assets.setdefault(name, asset)

    item = build_item(
        eopf_feature,
        eopf_origin_datetime,
        product_name,
        dpr_processor,
        assets=assets,
    )
    return item


def clean_paths(paths: list[str], logger, *, remove_empty_parents: bool = True) -> None:
    """Delete directories listed in paths, logging outcomes.

    The paths are in the folder of the run on the shared disk (<absolute path>/<job identifier>/<name>): this folder is
    deleted too when it is empty, i.e. when all the files of the run are deleted.

    Args:
        paths: List of filesystem paths to remove.
        logger: Prefect logger for informational messages.
        remove_empty_parents: Also remove empty immediate parent directories.
    """
    logger.info(f"Cleaning up temporary paths: {paths}")
    run_folders = []
    for path in paths:
        try:
            if not osp.exists(path):
                logger.warning(f"Autoclean: path does not exist {path}, skipping.")
                continue
            if osp.isdir(path):
                shutil.rmtree(path)
                logger.info(f"Autoclean: removed directory {path}")
                if remove_empty_parents and (run_folder := osp.dirname(osp.normpath(path))) not in run_folders:
                    run_folders.append(run_folder)
            else:
                logger.warning(f"Autoclean: expected directory but found file {path}, skipping.")
        except Exception as e:  # pylint: disable=broad-exception-caught
            logger.warning(f"Autoclean failed for the shared path {path}: {e}")
    for run_folder in run_folders:
        try:
            os.rmdir(run_folder)
            logger.info(f"Autoclean: removed empty directory {run_folder}")
        except OSError:
            # Not empty, e.g. intermediate products of the run without autoclean
            pass


def owned_temporary_paths(payload: PayloadSchema, logger) -> list[str]:
    """Return only temporary directories identified as belonging to this processing attempt."""
    job_id = payload.temporary_job_id
    attempt_id = payload.temporary_attempt_id
    paths = list(payload.autoclean_workflow_temporary_paths)
    general = payload.general_configuration
    if general and general.autoclean_temporary_folder and general.temporary__folder:
        parsed = urlparse(general.temporary__folder)
        if parsed.scheme == "file" and parsed.netloc in ("", "localhost"):
            paths.append(unquote(parsed.path))
        elif not parsed.scheme:
            paths.append(general.temporary__folder)
        else:
            logger.warning("Autoclean skipped unrecognized temporary path %r", general.temporary__folder)

    owned = []
    for path in dict.fromkeys(paths):
        candidate = Path(path)
        invalid_ids = not isinstance(job_id, UUID) or not isinstance(attempt_id, UUID)
        invalid_location = not candidate.is_absolute() or ".." in candidate.parts
        invalid_ownership = (
            candidate.name != str(attempt_id)
            or candidate.parent.name not in ("temporary", "workflow-temporary")
            or candidate.parent.parent.name != str(job_id)
        )
        follows_symlink = (
            candidate.is_symlink() or candidate.parent.is_symlink() or candidate.parent.parent.is_symlink()
        )
        if invalid_ids or invalid_location or invalid_ownership or follows_symlink:
            logger.error("Autoclean refused unowned temporary path %r", path)
            continue
        owned.append(path)
    return owned


def clean_owned_temporary_paths(payload: PayloadSchema, logger, *, cpm_only: bool = False) -> None:
    """Remove owned attempt directories without following symlinks in their run directories."""
    if not shutil.rmtree.avoids_symlink_attacks or not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_DIRECTORY"):
        logger.error("Autoclean unavailable: safe directory-relative deletion is not supported.")
        return
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    for path in owned_temporary_paths(payload, logger):
        candidate = Path(path)
        if cpm_only and candidate.parent.name != "temporary":
            continue
        try:
            job_fd = os.open(candidate.parent.parent, flags)
            try:
                parent_fd = os.open(candidate.parent.name, flags, dir_fd=job_fd)
                try:
                    shutil.rmtree(candidate.name, dir_fd=parent_fd)
                finally:
                    os.close(parent_fd)
            finally:
                os.close(job_fd)
            logger.info("Autoclean removed temporary directory %s", path)
        except FileNotFoundError:
            logger.info("Autoclean temporary directory already absent: %s", path)
        except OSError as exc:
            logger.error("Autoclean failed for temporary directory %s: %s", path, exc)


@task(name="Update eopf assets")
def update_eopf_assets(
    env,
    input_products: list[FlowInputProduct],
    payload: PayloadSchema,
    dpr_processor: str,
) -> list[DprProcessedItemMetadata]:
    """Update EOPF assets by extracting metadata and creating STAC items.

    This Prefect task processes output products from a DPR (Data Processing Request)
    workflow, extracts EOPF (Earth Observation Processing Framework) metadata from
    the Zarr (v2 or v3) root group attributes, and generates STAC (SpatioTemporal
    Asset Catalog) items for each discovered product.

    Workflow:
        1. Finds the Zarr product stores in the output product paths with the zarr library
        2. Reads and validates EOPF discovery metadata from each Zarr root group attributes
        3. Extracts product type information
        4. Creates corresponding STAC items for catalog registration

    Args:
        env: Environment configuration object containing runtime settings.
        input_products: Source product references (excluding auxiliary inputs).
        payload: PayloadSchema object containing I/O configuration, including
            output_product paths to scan for Zarr products.
        dpr_processor: str
            DPR processor name

    Returns:
        A list of DprProcessedItemMetadata objects, each containing:
            - stac_item (Item): STAC item created from EOPF metadata.
            - product_type (str): Product type extracted from the Zarr root attributes.
            - output_product_id (str): The ID of the original output product.

    Raises:
        RuntimeError: If any Zarr product metadata cannot be read or does not contain
            required EOPF discovery metadata (stac_discovery.properties).

    Notes:
        - Requires Zarr root attributes to follow EOPF metadata conventions
        - Each Zarr root group must contain stac_discovery.properties.product:type
        - Uses S3 storage backend (via s3_list and read_zarr_attributes functions)
    """
    logger = get_logger()
    logger.info("Starting EOPF asset update.")
    logger.info(f"Payload received: {payload}")
    logger.info(f"Input products: {input_products}")

    if payload.io is None:
        raise RuntimeError("Payload io configuration is missing.")
    # Get all Zarr stores found in the output products paths
    zarr_stores = []
    # Files written by the processor
    output_files: list[str] = []
    for prod in payload.io.output_products:
        path = prod.path
        files = s3_list(path)
        output_files.extend(files)
        # Keep track of which output product ID each Zarr store belongs to
        for name, store_uri in find_zarr_stores(files, path):
            zarr_stores.append((name, store_uri, prod.id))
        logger.info(
            f"The output product section {prod.id} has been added to the list, "
            "and all product types found at this path will be published to the catalog. "
            f"The path is {path}",
        )

    # List & extract
    logger.info(
        f"Found {len(zarr_stores)} Zarr stores from {len(payload.io.output_products)} "
        f"output product sections from payload. The list with products to be published: {zarr_stores}",
    )

    input_items = get_input_product_items(env, input_products) if input_products and zarr_stores else []
    # Copy the first available station, preserving the input property value.
    acquisition_station_properties = {}
    for input_item in input_items:
        properties = input_item.to_dict().get("properties", {})
        if "sat:acquisition_station" in properties:
            acquisition_station_properties["sat:acquisition_station"] = properties["sat:acquisition_station"]
            logger.info(
                f"Copying sat:acquisition_station={properties['sat:acquisition_station']!r} "
                "from input products to output STAC items.",
            )
            break

    # C1.1 Add the property eopf:origin_datetime with value equal to the maximum
    # eopf:origin_datetime among all input products (excluding ADFS inputs)
    # Note: input_products != input_adfs
    # disabled for mockup
    if dpr_processor.lower() in ["mockup"]:
        eopf_origin_datetime = "2026-01-01T00:00:00Z"
    elif input_products and zarr_stores:
        eopf_origin_datetime = compute_eopf_origin_datetime(env, input_products, items=input_items)
    else:
        eopf_origin_datetime = None

    # Remove the credentials that the processor wrote in the metadata of its products, e.g. the EarthDataHub API key
    # in the URL of the DEM, before publishing them
    if cleaned_files := remove_credentials_from_zarr_metadata(output_files):
        logger.warning(
            f"Credentials removed from the URLs of {len(cleaned_files)} Zarr metadata files: {cleaned_files}",
        )

    items_metadata = []
    for product_name, zarr_s3_location, output_product_id in zarr_stores:
        logger.info(f"Product = {product_name} | zarr = {zarr_s3_location}")
        # Read the root group attributes, whatever the Zarr format (v2 or v3).
        try:
            zarr_attributes = read_zarr_attributes(zarr_s3_location)
        except Exception as err:
            logger.error(f"Could not read Zarr metadata from {zarr_s3_location}: {err}. Exiting.")
            raise RuntimeError(f"Could not read Zarr metadata from {zarr_s3_location}. Exiting.") from err
        logger.debug(f"DPR processor attributes {zarr_attributes}")

        # Extract EOPF info
        if "stac_discovery" not in zarr_attributes or "properties" not in zarr_attributes["stac_discovery"]:
            logger.error(f"Zarr product {zarr_s3_location} does not contain EOPF discovery metadata. Exiting.")
            raise RuntimeError(f"Zarr product {zarr_s3_location} does not contain EOPF discovery metadata. Exiting.")

        product_type = zarr_attributes["stac_discovery"]["properties"].get("product:type", None)
        logger.info(f"Extracted EOPF product type: {product_type}")

        eopf_item = zarr_attributes["stac_discovery"]
        logger.debug(f"EOPF discovery metadata extracted: {eopf_item}")

        eopf_item["properties"].update(acquisition_station_properties)

        # Build STAC items
        zarr_zip_href = find_zarr_zip(zarr_s3_location)
        if zarr_zip_href:
            logger.info(f"Found zarr.zip associated with product {product_name}: {zarr_zip_href}")
            logger.warning(
                f"The credentials of the URLs are not removed from the metadata of {zarr_zip_href}, "
                "only from those of the Zarr product",
            )
        # The item ID is the product ID given by the processor, the product name is the name of the store, e.g. a
        # UUID given by the payload
        item_id = eopf_item.get("id") if isinstance(eopf_item.get("id"), str) and eopf_item["id"] else None
        stac_item = create_stac_item(
            eopf_origin_datetime,
            eopf_item,
            zarr_s3_location,
            product_name,
            dpr_processor,
            zarr_zip_href,
            item_id=item_id,
            sub_product_assets=build_sub_product_assets(eopf_item, zarr_s3_location, output_files),
        )

        items_metadata.append(
            DprProcessedItemMetadata(
                stac_item=stac_item,
                product_type=product_type,
                output_product_id=output_product_id,
            ),
        )
        logger.info(f"Added one stac item metadata to the already existing list. Length: {len(items_metadata)}.")

    logger.info(f"List with stac_items to be published: {items_metadata}.")
    return items_metadata


def get_input_product_items(env, input_products) -> list[Item]:
    """Retrieve source STAC items, excluding auxiliary inputs, once per update."""
    logger = get_logger()
    items: list[Item] = []
    if not input_products:
        logger.error("No valid input products found to compute eopf:origin_datetime. Exit")
        raise RuntimeError("No valid input products found to compute eopf:origin_datetime")

    for input_product in input_products:
        item_id = input_product.item_id
        collection_name = input_product.collection_name
        try:
            future = catalog_flow.get_item.submit(
                env.serialize(),
                collection_name,
                item_id,
            )
            # Prefect resolves the async task before returning its result.
            item = cast(Item | None, future.result())
            if not item:
                logger.error(
                    f"Expected valid input product item {item_id} was not found"
                    " to compute eopf:origin_datetime. Exit",
                )
                raise RuntimeError(
                    f"Expected valid input product item {item_id} was not found to compute eopf:origin_datetime",
                )
            items.append(item)
        except RuntimeError as rte:
            logger.exception(f"Failed to get item '{item_id}' from collection '{collection_name}'")
            raise RuntimeError("No valid items found to compute eopf:origin_datetime") from rte

    logger.info(f"Items matching input found in catalog: {len(items)}")

    return items


def compute_eopf_origin_datetime(env, input_products, *, items: list[Item] | None = None) -> str:
    """
    Compute the maximum ``eopf:origin_datetime`` across all input products.

    For each input product, this function retrieves the corresponding item
    from the catalog using its item ID and collection ID, extracts the
    ``eopf:origin_datetime`` property, and returns the latest (maximum)
    datetime value found.

    If an item cannot be retrieved from the catalog, processing fails.
    Already retrieved items can be supplied to avoid duplicate catalog requests.

    Parameters
    ----------
    env : object
        Execution environment object used to serialize and pass context
        to the catalog flow.
    input_products : Iterable[FlowInputProduct]
        Input products with item IDs and collection names.
    items : list[Item] | None
        Previously retrieved input STAC items, if available.

    Returns
    -------
    str
        ISO 8601 string representing the maximum ``eopf:origin_datetime``
        found among all retrieved items. Raises ValueError if no origin
        datetimes are found.
    """
    logger = get_logger()
    if items is None:
        items = get_input_product_items(env, input_products)

    dates = [
        datetime.datetime.fromisoformat(origin_dt.replace("Z", "+00:00"))
        for item in items
        if (origin_dt := item.to_dict().get("properties", {}).get("eopf:origin_datetime"))
    ]

    try:
        max_eopf_datetime = max(dates).isoformat()
    except ValueError as ve:
        logger.exception("Failed to compute maximum eopf:origin_datetime")
        raise ValueError("Maximum eopf datetime could not be computed") from ve

    logger.info(f"Maximum eopf datetime computed from all items is {max_eopf_datetime}")
    return max_eopf_datetime


@task(name="run-processor")
async def run_processor(
    env: FlowEnvArgs,
    processor: str,
    payload: PayloadSchema,
    cluster_info: ClusterInfo,
    s3_payload_run: str,
    input_products: list[FlowInputProduct],
) -> list[DprProcessedItemMetadata]:
    """
    Run the DPR processor.

    Args:
        env: Prefect flow environment
        processor: DPR processor name
        s3_payload_run: S3 bucket location of the output final DPR payload file.
    """
    logger = get_logger()

    # Init flow environment and opentelemetry span
    flow_env = FlowEnv(env)
    with flow_env.start_span(__name__, "run-processor"):
        if payload.io is None:
            raise ValueError("Payload io configuration is missing.")
        # First, remove the output products that are not final products from
        # the payload to avoid triggering the catalog registration for them
        # Create a temporary list for keeping track of products to keep
        kept_products = []
        # List of paths to delete if autoclean is enabled
        paths_to_delete: list[str] = []

        # Iterate over the original products
        for prod in payload.io.output_products:
            if prod.final_product:
                kept_products.append(prod)
            else:
                logger.info(f"Output product {prod.id} is not marked as final_product, skipping catalog registration.")
            # Record autoclean path for any product with autoclean=True
            if prod.autoclean and prod.path not in paths_to_delete:
                paths_to_delete.append(prod.path)

        # Update the original output_products list with the kept products
        payload.io.output_products[:] = kept_products

        record_performance_indicators(  # type: ignore
            start_date=datetime.datetime.now(),
            status="OK",
            dpr_processing_input_stac_items=s3_payload_run,
            payload=payload,
            dpr_processor_name=processor,
        )
        # Trigger the processor run from the dpr service
        dpr_client: DprClient = flow_env.rs_client.get_dpr_client()
        start_time = time.time()
        s3_payload_dir = osp.dirname(s3_payload_run)
        s3_payload_filename = osp.basename(s3_payload_run)
        is_local_path = not s3_payload_run.startswith(("s3://", "S3://"))
        logger.info(
            f'Triggering DPR processor {processor!r} with payload file "'
            f"{s3_payload_filename!r} in {'local' if is_local_path else 'S3'} dir "
            f"{s3_payload_dir!r} from s3_payload_run {s3_payload_run!r}",
        )
        logger.info(f"Triggering DPR processor {processor!r}")

        def clean_after_error() -> None:
            logger.warning("Cleaning temporary paths after a DPR error; Dask tasks may still be running.")
            clean_owned_temporary_paths(payload, logger)

        try:
            job_status = dpr_client.run_process(
                process=processor,
                cluster_info=cluster_info,
                s3_config_dir=s3_payload_dir,
                payload_subpath=s3_payload_filename,
                s3_report_dir=s3_payload_dir,
            )
        except (Exception, asyncio.CancelledError):
            clean_after_error()
            raise
        completed = False
        try:
            dpr_client.wait_for_job(
                job_status,
                logger,
                f"{processor!r} processor",
                process_id=processor,
            )
            completed = True
        except (Exception, asyncio.CancelledError):
            clean_after_error()
            raise
        finally:
            logger.info(f"Processor execution time: {str(timedelta(seconds=time.time() - start_time))}")
            if is_local_path:
                # For local paths, the processor writes reports to the local directory directly
                local_report_dir = osp.join(s3_payload_dir, "reports")
                local_log_file = osp.join(
                    local_report_dir,
                    Path(s3_payload_filename).with_suffix(".processor.log").name,
                )
                logger.info(f"Reading processor log file from local path: {local_log_file!r}")
                try:
                    async with await anyio.open_file(local_log_file, encoding="utf-8") as opened:
                        s3_log_file = await opened.read()
                        for entry in parse_logs(s3_log_file):
                            level = entry["level"].strip().lower()
                            getattr(logger, level, logger.info)(entry["message"])
                except FileNotFoundError:
                    logger.info(f"No processor log file was found at: {local_log_file!r}")
            else:
                # Download reports folder from the s3 bucket
                with tempfile.TemporaryDirectory() as tmpdir:
                    await prefect_utils.s3_download_dir(s3_payload_dir, tmpdir)
                    local_log_file = osp.join(
                        tmpdir,
                        "reports",
                        Path(s3_payload_filename).with_suffix(".processor.log").name,
                    )
                    try:
                        async with await anyio.open_file(local_log_file, encoding="utf-8") as opened:
                            s3_log_file = await opened.read()
                            for entry in parse_logs(s3_log_file):
                                level = entry["level"].strip().lower()
                                getattr(logger, level, logger.info)(entry["message"])
                    except FileNotFoundError:
                        logger.info(f"No processor log file was uploaded under: {s3_payload_dir!r}")
            # After processing, clean up autoclean paths. IMPORTANT : the shared disk has to be mounted
            # in the current flow environment (prefect worker) for this to work ! So, the shared_disk has to be
            # mounted in both dask worker environment (where the processor runs) and in the prefect worker
            # environment (where this flow runs)
            if completed:
                clean_paths(paths_to_delete, logger, remove_empty_parents=False)
                clean_owned_temporary_paths(payload, logger, cpm_only=True)

        items_metadata = update_eopf_assets(flow_env, input_products, payload, processor)
        eopf_stac_items = [asset.stac_item for asset in items_metadata]
        eopf_types = [asset.product_type for asset in items_metadata]

        # Wait for the job to finish
        record_performance_indicators(  # type: ignore
            stop_date=datetime.datetime.now(),
            status="OK",
            stac_items=eopf_stac_items,
            payload=payload,
            dpr_processor_name=processor,
            eopf_types=eopf_types,
        )
        return items_metadata
