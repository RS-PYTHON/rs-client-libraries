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

"""Prefect flows and tasks for on-demand SAFE -zarr conversion."""

import os
import re
from typing import Any, cast
from urllib.parse import unquote, urlparse

from prefect import flow, task
from pystac import Item, ItemCollection, Link

from rs_client.ogcapi.dpr_client import ClusterInfo, DprClient
from rs_client.stac.catalog_client import CatalogClient
from rs_workflows import catalog_flow
from rs_workflows.dpr_flow import create_stac_item
from rs_workflows.flow_utils import (
    ConversionIn,
    DprProcessedItemMetadata,
    FlowEnv,
    FlowEnvArgs,
    FlowGeneratedProduct,
    RetryConfig,
)
from rs_workflows.payload_generator import (
    fetch_csv_from_endpoint,
    find_s3_output_bucket,
)
from rs_workflows.product_type_mapping import find_product_type
from rs_workflows.staging_flow import staging_task
from rs_workflows.utils.prefect import get_logger
from rs_workflows.utils.utils import (
    asset_unzip_decompress_task,
    get_archived_item_indexes,
)
from rs_workflows.utils.zarr_utils import read_zarr_attributes

# Path of an item href in the RS-Python catalog: /catalog/collections/<owner>:<collection>/items/<item ID>
RSPY_CATALOG_ITEM_PATH = re.compile(
    r"/catalog/collections/(?P<owner>[^/:]+):(?P<collection>[^/]+)/items/(?P<item_id>[^/]+)/?$",
)


def parse_rspy_catalog_item_href(href: str | None, catalog_hrefs: list[str]) -> tuple[str, str, str] | None:
    """
    Return the owner, collection and item ID of an item href of the RS-Python catalog, or None for another href
    (e.g. an item of the CDSE STAC catalog).

    Args:
        href: STAC item href.
        catalog_hrefs: URLs of the RS-Python catalog, e.g. its public and its cluster-internal URLs. The href must
            have the hostname of one of them.
    """
    if not href:
        return None
    parsed_href = urlparse(href)
    catalog_hostnames = {urlparse(catalog_href).hostname for catalog_href in catalog_hrefs} - {None}
    if not parsed_href.hostname or parsed_href.hostname not in catalog_hostnames:
        return None
    match = RSPY_CATALOG_ITEM_PATH.search(parsed_href.path)
    if not match:
        return None
    return unquote(match["owner"]), unquote(match["collection"]), unquote(match["item_id"])


def resolve_generated_product(
    output_product_type: str,
    generated_products: list[FlowGeneratedProduct],
) -> FlowGeneratedProduct:
    """Find the generated product mapping for the computed output product type."""
    fallback_generated_product = None

    for generated_product in generated_products:
        # SAFE conversion uses the computed EOPF product type as output product id/name.
        if generated_product.name != output_product_type:
            continue

        # Prefer the strict mapping: exact generated product name and exact product type.
        if generated_product.product_type == output_product_type:
            return generated_product

        # Keep the same fallback convention as catalog publishing: exact name with wildcard type.
        if generated_product.product_type == "*" and fallback_generated_product is None:
            fallback_generated_product = generated_product

    if fallback_generated_product:
        if not fallback_generated_product.collection_name:
            raise ValueError(
                f"collection_name is mandatory when product_type is '*' for {output_product_type!r}",
            )
        return fallback_generated_product

    raise ValueError(
        f"No generated product mapping found for output product type {output_product_type!r}: " f"{generated_products}",
    )


def zarr_item_id(zarr_uri: str) -> str:
    """
    Return the catalog item ID of a Zarr product converted from a SAFE product, from its URI or its name.

    The '.zarr' extension is removed if the product name is a valid EOPF product name (starting with 'S0'), otherwise it
    is kept, to avoid conflicts with the legacy SAFE product of the same name in the catalog.
    """
    item_id = os.path.basename(zarr_uri.rstrip("/"))
    if item_id.startswith("S0"):
        item_id = item_id.removesuffix(".zarr")
    return item_id


def converted_item_id(safe_product: str) -> str:
    """
    Return the catalog item ID of the Zarr product converted from a SAFE product by the 'convert-safe' flow.

    The DPR service names the converted product after the SAFE product, without its extensions ('.SAFE', '.zip'...),
    with the '.zarr' extension.

    Args:
        safe_product: Item ID, name or URI of the SAFE product, e.g.
            'S1C_IW_SLC__1SDV_20260408T174632_20260408T174659_007128_00E6F6_E998', with or without '.SAFE' or
            '.SAFE.zip'.
    """
    basename = safe_product.rstrip("/").rsplit("/", 1)[-1].split(".", 1)[0]
    return zarr_item_id(f"{basename}.zarr")


def read_zarr_stac_item(zarr_uri: str) -> Item:
    """Read root attributes from Zarr v2 or v3 and build the STAC item generated by EOPF."""
    zarr_uri = zarr_uri.rstrip("/")

    # The STAC item is built from the EOPF discovery payload embedded in the Zarr metadata.
    stac_discovery = read_zarr_attributes(zarr_uri).get("stac_discovery")
    if not isinstance(stac_discovery, dict) or "properties" not in stac_discovery:
        raise RuntimeError(f"Missing 'stac_discovery' metadata in {zarr_uri}")

    # Reuse the existing DPR STAC builder so the SAFE conversion output follows
    # the same catalog item shape as the other DPR products.
    item_id = zarr_item_id(zarr_uri)
    return create_stac_item(
        eopf_origin_datetime=None,
        eopf_feature=stac_discovery,
        s3_data_location=zarr_uri,
        product_name=item_id,
        dpr_processor="safe_to_zarr",
    )


def ensure_eopf_origin_datetime(converted_item: Item, safe_item: Item) -> None:
    """
    Ensure that the converted item has the 'eopf:origin_datetime' property, mandatory for the DPR processings
    which compute the origin datetime of their outputs from their input products.

    The property (https://github.com/CS-SI/eopf-stac-extension) is the date time of the input data considered
    to create the item. The conversion does not change the input data, so the converted item takes the value
    of the SAFE item when the conversion tool did not set it.

    Raises:
        RuntimeError: if neither the converted item nor the SAFE item has the property.
    """
    if converted_item.properties.get("eopf:origin_datetime"):
        return
    origin_datetime = safe_item.properties.get("eopf:origin_datetime")
    if not origin_datetime:
        raise RuntimeError(
            f"Missing 'eopf:origin_datetime' in both the converted item {converted_item.id!r} "
            f"and the SAFE item {safe_item.id!r}",
        )
    get_logger().info(
        f"Converted item {converted_item.id!r} has no 'eopf:origin_datetime': "
        f"using the one of the SAFE item {safe_item.id!r}: {origin_datetime}",
    )
    converted_item.properties["eopf:origin_datetime"] = origin_datetime


@task(name="SAFE conversion")
async def safe_conversion_task(
    env: FlowEnvArgs,
    payload: dict,
    cluster_info: ClusterInfo,
) -> dict[str, Any]:
    """Submit and monitor the SAFE-to-Zarr DPR conversion job."""
    logger = get_logger()
    flow_env = FlowEnv(env)
    with flow_env.start_span(__name__, "safe-conversion"):
        # Use the DPR service client to submit and monitor the SAFE-to-Zarr conversion job.
        dpr_client: DprClient = flow_env.rs_client.get_dpr_client()
        logger.info(f"Triggering SAFE conversion with payload: {payload}")
        job_status = dpr_client.run_conv_safe_zarr(payload, cluster_info)
        conversion_result = dpr_client.wait_for_job(
            job_status,
            logger,
            "SAFE conversion",
            process_id="conv_safe_zarr",
        )
        logger.info(f"SAFE conversion completed with result: {conversion_result}")
        # The generic DPR client annotation is list[dict], but conv_safe_zarr returns one result dictionary.
        result = cast(dict[str, Any], conversion_result)
        # e.g. the Sentinel-1 SLC products are written in the S1 ARD format, not compatible with CPM 3.0.0
        if warning := result.get("warning"):
            logger.warning(f"Converted product {result.get('zarr_uri')!r}: {warning}")
        return result


@task(name="Cleanup staged SAFE item")
async def cleanup_staged_safe_item_task(
    env: FlowEnvArgs,
    collection_id: str,
    item_id: str,
) -> None:
    """Remove the staged SAFE item from the catalog after conversion."""
    logger = get_logger()
    flow_env = FlowEnv(env)
    with flow_env.start_span(__name__, "cleanup-staged-safe-item"):
        catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
        logger.info(f"Removing staged SAFE item {item_id!r} from output collection {collection_id!r}.")
        catalog_client.remove_item(collection_id, item_id, raise_for_status=False)
        logger.info(f"Removed staged SAFE item {item_id!r} from output collection {collection_id!r}.")


@flow(name="convert-safe")
async def on_demand_conversion(
    conversion_input: ConversionIn,
    retry_config: RetryConfig = RetryConfig(),  # type: ignore
):
    """
    Convert a legacy SAFE product to its EOPF (Zarr) counterpart on demand.

    The flow stages the input SAFE product into the target catalog collection, or
    reads it from the RS-Python catalog if 'stac_input' is already an item of this catalog,
    prepares its assets (decompressing/unzipping archived items when needed),
    maps the legacy product type to the corresponding output product type, then
    runs the conversion and publishes the generated product.

    Args:
        conversion_input: Conversion parameters (STAC input, environment, target
            collection mapping and optional selected assets).
        retry_config: Retry policy applied to the staging task.
    """
    logger = get_logger()
    logger.info(f"Starting on-demand conversion flow with input: {conversion_input}")
    flow_env = FlowEnv(conversion_input.env)

    with flow_env.start_span(__name__, "legacy-conversion"):
        # Check the output collection first, to report a configuration error before staging or converting anything
        await catalog_flow.check_collections_exist(
            flow_env,
            catalog_flow.get_generated_product_collections(
                [conversion_input.generated_product_to_collection_identifier],
            ),
        )

        # stac_input is str | dict; normalize once so all downstream code works uniformly.
        stac_item: str | dict[str, Any] = conversion_input.stac_input
        stac_item_id = stac_item.split("/")[-1] if isinstance(stac_item, str) else stac_item["features"][0]["id"]
        original_stac_href = None
        if isinstance(stac_item, str):
            original_stac_href = stac_item
        else:
            input_feature = stac_item["features"][0]
            original_stac_href = next(
                (link["href"] for link in input_feature.get("links", []) if link.get("rel") == "self"),
                input_feature["id"],
            )

        # The SAFE item is either already staged in the RS-Python catalog, or staged by this flow
        # in the output collection. The RS-Python catalog is reached with its public URL (RSPY_WEBSITE)
        # or its cluster-internal URL (RSPY_HOST_CATALOG).
        catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
        catalog_hrefs = [
            href for href in (catalog_client.rs_server_href, catalog_client.href_service) if isinstance(href, str)
        ]
        catalog_item = parse_rspy_catalog_item_href(original_stac_href, catalog_hrefs)
        already_staged = catalog_item is not None
        staging_owner: str | None = None
        staging_collection: str | None
        if catalog_item:
            staging_owner, staging_collection, stac_item_id = catalog_item
        else:
            staging_collection = conversion_input.generated_product_to_collection_identifier.collection_name
        if staging_collection is None:
            raise ValueError("collection_name is required to stage and retrieve the SAFE item")

        # 1. stage, if the SAFE item is not already staged in the RS-Python catalog
        if already_staged:
            logger.info(
                f"Reading the SAFE item {stac_item_id!r} already staged in the {staging_collection!r} collection "
                f"of {staging_owner!r}",
            )
        else:
            logger.info("Staging task submitted, waiting for completion...")
            legacy_product = staging_task.with_options(
                retries=retry_config.staging_retries,
                retry_delay_seconds=retry_config.staging_retry_delay,
            ).submit(
                flow_env.serialize(),
                stac_input=conversion_input.stac_input,
                catalog_collection_identifier=staging_collection,
                asset_names=conversion_input.selected_assets or {"product"},
                poll_interval=10,
            )
            # Prefect resolves the async task result before result() returns; its Future type does not reflect that.
            staging_results = cast(dict[str, dict], legacy_product.result())

            for job_name, job_result in staging_results.items():
                if job_result.get("status") != "successful":
                    raise RuntimeError(
                        f"Staging job {job_name!r} failed with status {job_result.get('status')!r}: "
                        f"{job_result.get('message')}",
                    )

        catalog_items = ItemCollection(
            catalog_client.get_items(
                collection_id=staging_collection,
                items_ids=[stac_item_id],
                owner_id=staging_owner,
            ),
        )
        logger.info(f"Retrieved catalog items: {catalog_items.to_dict()}")

        if not catalog_items.items:
            if already_staged:
                raise RuntimeError(
                    f"SAFE item {stac_item_id!r} not found in the {staging_collection!r} collection of "
                    f"{staging_owner!r}",
                )
            # Staging can report a "successful" job while staging nothing (e.g. when the
            # requested assets don't match any asset of the input item), which leaves the
            # collection empty. Fail explicitly instead of raising an opaque IndexError.
            raise RuntimeError(
                f"Staging produced no catalog item for {stac_item_id!r} in collection "
                f"{staging_collection!r}. Check that 'selected_assets' matches an asset "
                f"name of the input item (e.g. 'product').",
            )

        # Start from the staged catalog item; if it contains an archived SAFE asset,
        # step 2 will replace this with the uncompressed item.
        safe_item = catalog_items.items[0]

        # 2. Prepare assets for conversion (e.g. unzip if needed)
        try:
            for idx in get_archived_item_indexes(catalog_items):
                safe_zipped_item = catalog_items.items[idx]
                logger.info(f"Processing item {safe_zipped_item.id} for asset extraction...")
                safe_unzipped_item = asset_unzip_decompress_task.submit(safe_zipped_item, True)
                safe_item = safe_unzipped_item.result()  # type: ignore[assignment]
                safe_item.assets.pop("product", None)
                catalog_client.update_item(safe_item)
        except Exception as err:
            raise RuntimeError(
                "Error while trying to update the item collection with the uncompressed/unzipped items. "
                "This error is likely due to a failure in the asset_unzip_decompress_task. "
                "Check previous logs for more details.",
            ) from err
        logger.info(f"Asset preparation completed, proceeding with conversion... {safe_item.to_dict()}")
        logger.info("Staging task completed, proceeding with conversion...")

        # 3. compute the output product type from the product type mapping

        legacy_product_type = safe_item.properties["product:type"]  # ex: IW_SLC__1S
        logger.info(f"Legacy SAFE product type used for mapping: {legacy_product_type}")
        mapping = find_product_type(legacy_product_type)
        output_product_type = mapping["productType"]  # ex: S01SIWSLC
        if not output_product_type:
            raise RuntimeError(f"No product type mapping found for legacy product type {legacy_product_type!r}")
        logger.info(f"Resolved SAFE conversion output product type: {output_product_type}")

        # 4. compute the output bucket from the provided generated_product_to_collection_identifier mapping

        # Match the computed output product type with the flow input mapping.
        # This gives us the output collection requested by the caller.
        generated_product = resolve_generated_product(
            output_product_type,
            [conversion_input.generated_product_to_collection_identifier],
        )

        output_collection = generated_product.target_collection

        # Read the owner/collection/product-type to S3 bucket rules from OSAM.
        bucket_configuration = fetch_csv_from_endpoint(os.environ["RSPY_HOST_OSAM"] + "/internal/configuration")

        # Resolve the final S3 bucket using the same rules as generic DPR processing.
        output_bucket = find_s3_output_bucket(
            bucket_configuration,
            flow_env.owner_id,
            output_collection,
            output_product_type,
        )
        logger.info(f"Computed SAFE conversion output bucket: {output_bucket}")

        # DPR receives the output directory; EOPF appends the generated product name under it.
        output_zarr_dir_path = os.path.join(
            "s3://",
            output_bucket,
            flow_env.owner_id,
            output_collection,
        )

        # 5. convert to zarr
        # dpr_client.run_conv_safe_zarr(payload, cluster_info_eopf)
        # The staged catalog item must expose the SAFE product asset expected by the conversion step.
        # The item can also have other assets than the SAFE product, e.g. a thumbnail
        input_asset = (
            safe_item.assets.get("product")
            or next((asset for asset in safe_item.assets.values() if ".SAFE" in asset.href), None)
            or next(iter(safe_item.assets.values()), None)
        )
        if input_asset is None:
            raise RuntimeError(f"No SAFE asset found for item {safe_item.id!r}")

        href = input_asset.href.rstrip("/")
        if ".SAFE/" in href:
            input_safe_path = href.split(".SAFE/", 1)[0] + ".SAFE"
        else:
            marker = f"/{safe_item.id}/"
            if marker not in href:
                raise RuntimeError(
                    f"Cannot derive SAFE root path from asset href {href!r} and item id {safe_item.id!r}",
                )
            input_safe_path = href.split(marker, 1)[0] + f"/{safe_item.id}"
        logger.info(f"Using input SAFE path for conversion: {input_safe_path}")

        # Temporary local workaround: use the original input SAFE location until staging keeps file:local_path.
        # input_safe_path = original_input_safe_path
        # logger.info(f"Using original input SAFE path for conversion: {input_safe_path}")

        payload = {
            "input_safe_path": input_safe_path,
            "output_zarr_dir_path": output_zarr_dir_path,
            "zarr_format": conversion_input.zarr_format,
        }

        cluster_info = ClusterInfo(
            jupyter_token=os.environ["JUPYTERHUB_API_TOKEN"],
            dask_gateway_address=os.environ["DASK_GATEWAY_ADDRESS"],
            cluster_label=conversion_input.dask_cluster_label,
            cluster_instance=conversion_input.dask_cluster_instance or "",
        )

        conversion = safe_conversion_task.submit(
            flow_env.serialize(),
            payload,
            cluster_info,
        )
        conversion_result: dict[str, Any] = conversion.result()  # type: ignore[assignment]

        # 6. Read Zarr root attributes to get the STAC item.
        converted_zarr_uri = conversion_result["zarr_uri"]
        converted_item = read_zarr_stac_item(converted_zarr_uri)
        logger.info(f"Staged SAFE item geometry: {safe_item.geometry}")
        logger.info(f"Staged SAFE item bbox: {safe_item.bbox}")
        converted_item.geometry = safe_item.geometry
        converted_item.bbox = safe_item.bbox
        converted_item.properties["product:type"] = output_product_type
        ensure_eopf_origin_datetime(converted_item, safe_item)

        # Keep a reference to the staged SAFE item used as conversion input.
        staged_item = catalog_items.to_dict()["features"][0]
        derived_from_href = next(
            (link["href"] for link in staged_item.get("links", []) if link.get("rel") == "self"),
            original_stac_href or staged_item["id"],
        )
        converted_item.add_link(Link(rel="derived_from", target=derived_from_href, media_type="application/geo+json"))
        logger.info(f"Created STAC item from converted Zarr metadata: {converted_item.to_dict()}")

        # 7. upload to S3
        # 8. post / put to catalog
        processed_item = DprProcessedItemMetadata(
            output_product_id=generated_product.name,
            product_type=output_product_type,
            stac_item=converted_item,
        )
        published = catalog_flow.publish.submit(
            flow_env.serialize(),
            [conversion_input.generated_product_to_collection_identifier],
            [processed_item],
        )
        published.result()  # type: ignore[unused-coroutine]

        # 9. cleanup (legacy files, staging area), only if the SAFE item was staged by this flow
        if not already_staged:
            cleanup = cleanup_staged_safe_item_task.submit(flow_env.serialize(), output_collection, safe_item.id)
            cleanup.result()  # type: ignore[unused-coroutine]

        logger.info("On-demand conversion flow completed successfully.")
