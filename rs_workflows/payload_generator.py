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

"""This module contains functions to generate DPR payloads for RS-Server."""

import fnmatch
import os
from collections import defaultdict
from copy import deepcopy
from functools import partial
from pathlib import Path
from urllib.parse import urlparse, urlunparse
from uuid import UUID, uuid4

import requests
from prefect import task
from prefect.blocks.system import Secret
from pydantic import SecretStr
from pystac import Item

from rs_client.ogcapi.dpr_client import DprProcessor
from rs_client.stac.catalog_client import CatalogClient
from rs_common import prefect_utils
from rs_workflows.flow_utils import (
    DprProcessIn,
    FlowEnv,
    WriteEngine,
    select_generated_products,
)
from rs_workflows.payload_template import (
    AdfConfig,
    ExternalModule,
    GeneralConfiguration,
    InputProduct,
    IOConfig,
    OutputProduct,
    PayloadSchema,
    StoreParams,
    WorkflowStep,
)
from rs_workflows.storage_configuration import StorageConfig
from rs_workflows.utils.prefect import get_logger
from rs_workflows.utils.utils import (
    get_common_and_relative_paths,
    search_by_name,
    zarr_store_root,
)

FILEPATH_ENV_VAR = "BUCKET_CONFIG_FILE_PATH"
DEFAULT_FILEPATH = "/app/conf/expiration_bucket.csv"
RSPY_CATALOG_BUCKET = "rs-dev-cluster-catalog"
DATA_EDH_DOMAIN = "data.earthdatahub.destine.eu"

# Env var of the Destination Earth / EarthDataHub standard API key, used to read the Copernicus DEM. It is read from
# the Prefect blocks of the flow owner, not from the flow parameters that can be read by everyone in the Prefect UI.
EDH_API_KEY_ENV_VAR = "EDH_API_KEY"

CONFIG_DIR = Path(__file__).parent.parent / "config"

# Folder of a run where the processor writes its temporary files, in the temporary folder of the processing settings
RUN_TEMPORARY_FOLDER = "temporary"

# Engines of the output products that the options `write_engine` and `use_obstore` of the flow environment apply to
ZARR_WRITE_ENGINES = {WriteEngine.CPM_ZARR.value, WriteEngine.FAST_ZARR.value}


def _build_workflow_inputs(unit: dict, available_input_names: set[str] | None) -> dict[str, str]:
    """Map unit inputs to pipeline inputs or upstream workflow outputs."""
    inputs: dict[str, str] = {}
    for input_product in unit.get("input_products", []):
        if isinstance(input_product, dict) and "origin" in input_product and "name" in input_product:
            if input_product["origin"] == "pipeline_input":
                name = input_product["name"]
                if (
                    available_input_names is not None
                    and name not in available_input_names
                    and input_product.get("mandatory") is False
                ):
                    continue
                regex = input_product.get("regex", name)
                inputs[regex if regex is not None else name] = name
            else:
                inputs[input_product["regex"] if "regex" in input_product else input_product["name"]] = input_product[
                    "origin"
                ]
    return inputs


def _build_workflow_adfs(unit: dict) -> dict[str, str]:
    """Map named auxiliary data files to their payload identifiers."""
    adfs: dict[str, str] = {}
    for input_adf in unit.get("input_adfs", []):
        if isinstance(input_adf, dict) and "name" in input_adf:
            adfs[input_adf["name"]] = input_adf["name"]
    return adfs


def _is_snapshot(output: dict) -> bool:
    return output.get("origin") == "pipeline_internal" and output.get("final_product") is False


def _build_workflow_outputs(unit: dict, selected_output_names: set[str] | None) -> dict[str, str]:
    """Map selected unit outputs, preserving task table regexes."""
    outputs: dict[str, str] = {}
    for output_product in unit.get("output_products", []):
        if isinstance(output_product, dict) and "name" in output_product:
            if (
                not _is_snapshot(output_product)
                and selected_output_names is not None
                and output_product["name"] not in selected_output_names
            ):
                continue
            left_part = output_product["regex"] if "regex" in output_product else output_product["name"]
            right_part = output_product["name"]
            outputs[left_part] = right_part
    return outputs


def build_workflow_step(
    unit,
    selected_output_names: set[str] | None = None,
    *,
    available_input_names: set[str] | None = None,
):
    """
    Constructs a WorkflowStep instance from a unit configuration dictionary.

    This function parses the given processing unit definition, extracting input products,
    auxiliary data files (ADFs), and output products. It then returns a WorkflowStep
    object ready to be integrated into a full processing payload schema.

    Args:
        unit (dict): A dictionary defining a single workflow unit.
            Expected keys include:
                - "name" (str): The unit name.
                - "module" (str): The module path or identifier.
                - "input_products" (list[dict], optional): List of input product mappings.
                - "input_adfs" (list[dict], optional): List of auxiliary data files.
                - "output_products" (list[dict], optional): List of output product mappings.
        selected_output_names (set[str] | None): Output names selected by collection mappings.
            If provided, only these outputs are included in the step.
        available_input_names: Pipeline inputs supplied in the request. When provided, absent
            optional pipeline inputs are omitted.

    Returns:
        WorkflowStep: A fully initialized workflow step object.

    Raises:
        ValueError: If a required key is missing from the provided unit dictionary.
    """
    inputs = _build_workflow_inputs(unit, available_input_names)
    adfs = _build_workflow_adfs(unit)
    outputs = _build_workflow_outputs(unit, selected_output_names)
    try:
        return WorkflowStep(  # type: ignore
            name=unit["name"],
            active=unit.get("active", True),
            validate_output=False,
            module=unit["module"],
            processing_unit=unit.get("processing_unit", unit["name"].split(".")[0]),
            inputs=inputs or None,
            adfs=adfs or None,
            outputs=outputs or None,
            parameters=unit.get("parameters", None),
        )
    except KeyError as ke:
        raise ValueError(f"Key {ke} not found in unit list") from ke


def get_first_asset_dir(item: Item) -> str | None:
    """
    Returns the directory path (local or remote) derived from the href of the first asset in a pystac Item.

    Special case:
        If the first asset is a Zarr store (media_type "application/vnd+zarr"),
        the full href is returned unchanged, since it already represents a directory-like dataset.

    Args:
        item (pystac.Item): The STAC item containing assets.

    Returns:
        str | None: The resolved directory path or URL of the first asset, or None if no assets exist.
        Examples:
            s3://dev-bucket/path/to/folder.zarr
              ->  s3://dev-bucket/path/to/folder.zarr (Zarr store, returned as-is)
            s3://dev-bucket/path/to/cadu.raw  ->  s3://dev-bucket/path/to
            /local/path/to/file.raw       ->  /local/path/to
            https://example.com/data/file.tif -> https://example.com/data
    """
    if not item.assets:
        return None

    first_asset = next(iter(item.assets.values()))
    href = first_asset.href

    if first_asset.media_type == "application/vnd+zarr":
        return zarr_store_root(href)

    parsed = urlparse(href)

    # get directory part of the path
    dir_path = os.path.dirname(parsed.path)

    # rebuild full URL (keeping scheme and netloc)
    if parsed.scheme:
        return urlunparse((parsed.scheme, parsed.netloc, dir_path, "", "", ""))

    # local file
    return os.path.abspath(dir_path)


def wildcard_match(string, pattern):
    """
    Checks whether a given string matches a simple wildcard pattern.

    The wildcard character '*' is treated as a placeholder for any substring.
    For example:
    - 'abc*def' matches 'abcdef' and 'abcXYZdef'.
    - '*xyz' matches 'endxyz'.
    - '*' matches any string.

    Args:
        string (str): The string to check against the pattern.
        pattern (str): The wildcard pattern, which may include '*'.

    Returns:
        bool: True if the string matches the pattern, False otherwise.
    """
    return fnmatch.fnmatch(string, pattern or "*")


def fetch_csv_from_endpoint(endpoint: str) -> list[list[str]]:
    """
    Fetches a CSV file from rs-osam endpoint and returns it
    as a list of rows (each row is a list of strings).

    Raises:
        RuntimeError: If the endpoint cannot be reached
        or response cannot be parsed as CSV.
    """
    try:
        response = requests.get(endpoint, timeout=10)
        response.raise_for_status()
        data = response.json()  # already list[list[str]]
    except Exception as exc:
        raise RuntimeError(
            f"Failed to fetch storage configuration from rs-osam endpoint '{endpoint}': {exc}",
        ) from exc

    if not isinstance(data, list):
        raise RuntimeError(
            f"Invalid configuration format returned by rs-osam endpoint: expected list[list[str]], got {type(data)}",
        )

    for row in data:
        if not isinstance(row, list) or not all(isinstance(x, str) for x in row) or len(row) != 5:
            raise RuntimeError(
                "Invalid configuration format: expected list[list[str]] containing only strings",
            )

    return data


def find_s3_output_bucket(
    config_rows: list[list[str]],
    owner_id: str,
    output_collection: str,
    product_type: str,
) -> str:
    """
    Determines the appropriate S3 output bucket based on owner, collection, and product type.
    It is based on story 854

    The matching logic prioritizes:
        1. Exact owner and collection match.
        2. Fallback match for owner only.
        3. Global fallback bucket (all first 3 columns are '*').

    Args:
        config_rows (list[list[str]]): Parsed configuration rows from the configmap file.
        owner_id (str): Owner identifier of the processing job.
        output_collection (str): Collection name associated with the output.
        product_type (str): Product type identifier (e.g., 'S3OLC', 'S3MWR').

    Returns:
        str: The resolved S3 bucket name (from the fifth column of the configmap).

    Raises:
        RuntimeError: If no matching bucket is found in the configuration.
    """
    fallback_bucket = None
    fallback_bucket_owner_only = None
    logger = get_logger()

    for row in config_rows:
        # the expiration_delay (the fourth field) is not used
        logger.debug(f"Configuration bucket: Checking row {row}")
        owner_pat, coll_pat, prod_type_pat, _, bucket = row

        # Basic compatibility check using wildcard_match
        if (
            wildcard_match(owner_id, owner_pat)
            and wildcard_match(output_collection, coll_pat)
            and wildcard_match(product_type, prod_type_pat)
        ):
            # Rank 1: Exact owner and collection
            if owner_pat == owner_id and coll_pat == output_collection:
                logger.info(f"Configuration bucket: Return bucket (exact match): {bucket}")
                return bucket

            # Rank 2: owner_id match (coll_pat must be '*')
            if owner_pat == owner_id and coll_pat == "*":
                if fallback_bucket_owner_only is None:
                    fallback_bucket_owner_only = bucket
                    logger.info(f"Configuration bucket: owner only fallback bucket: {bucket}")

            # Rank 3: Global fallback (*, *, *)
            if owner_pat == "*" and coll_pat == "*" and prod_type_pat == "*":
                if fallback_bucket is None:
                    fallback_bucket = bucket
                    logger.info(
                        "Configuration bucket: global fallback bucket (all first 3 columns are '*'): "
                        f"{fallback_bucket}",
                    )
                else:
                    logger.warning(
                        "Multiple default configurations were found in the configuration map "
                        "(rs-catalog-staging-configmap), while only one is expected. The first "
                        f"one found ({fallback_bucket}) will be used, but please review your configmap to prevent "
                        "unexpected behaviors. Only a single entry should have the first three columns set to '*'",
                    )
    if fallback_bucket_owner_only:
        logger.info(f"Configuration bucket: Returning owner only fallback: {fallback_bucket_owner_only}")
        return fallback_bucket_owner_only

    if fallback_bucket:
        logger.info(f"Configuration bucket: Returning global fallback: {fallback_bucket}")
        return fallback_bucket

    raise RuntimeError(
        f"Unable to determine the output bucket for owner = '{owner_id}', "
        f"collection = '{output_collection}', type = '{product_type}'",
    )


def resolve_stac_input_path(catalog_client: CatalogClient, collection: str, stac_item_id: str) -> tuple[Item, str]:
    """
    Retrieves the S3 path of the first asset from a STAC item within a collection.

    Args:
        catalog_client (CatalogClient): Client instance used to query the STAC catalog.
        collection (str): The collection identifier in the catalog.
        stac_item_id (str): The STAC item identifier to resolve.

    Returns:
        tuple[Item, str]: The specified STAC item and the path to its first asset.

    Raises:
        RuntimeError: If the STAC item is missing or contains no assets.
    """
    stac_item = catalog_client.get_item(collection, stac_item_id)
    if stac_item is None:
        raise RuntimeError(f"STAC item '{stac_item_id}' not found in collection '{collection}'.")

    stac_item_path = get_first_asset_dir(stac_item)
    if not stac_item_path:
        raise RuntimeError(f"STAC item '{stac_item_id}' in collection '{collection}' has no assets.")

    return stac_item, stac_item_path


def build_input_products(
    unit,
    dpr_process_in: DprProcessIn,
    storage_configuration: StorageConfig,
    catalog_client: CatalogClient,
) -> list[InputProduct]:
    """
    Builds the list of input product configurations for a workflow step.

    Each input product is resolved by matching the dpr process definition
    against the unit configuration and querying the STAC catalog for its asset path.

    Args:
        unit (dict): Workflow unit definition containing input product metadata.
        dpr_process_in (DprProcessIn): Input configuration for the dpr processing prefect flow.
        storage_configuration (StorageConfig): Storage configuration parameters (S3 credentials, etc.). TODO ! as
        written in the comment from story 800, point 3: About the storage_configuration : for the time being,
        just consider s3 configuration. No credential should be revealed. It is up to CPM to resolve secret.
        catalog_client (CatalogClient): Client for querying STAC collections and items.

    Returns:
        list[InputProduct]: A list of input product configuration objects.

    Raises:
        RuntimeError: If an expected input product or STAC item cannot be found.
    """
    inputs = []

    # Group input products by name (needed for inputs of type regex)
    grouped_products = defaultdict(list)
    for input_product in dpr_process_in.input_products:
        grouped_products[input_product.name].append(input_product)

    # Iterate over each group of products
    for product_name, products in grouped_products.items():
        mapping = search_by_name(unit.get("input_products", []), product_name)
        if not mapping:
            raise RuntimeError(f"Couldn't find any input for task table entry '{product_name}'")
        if mapping.get("origin") not in (None, "pipeline_input"):
            continue  # Upstream products are passed by CPM, without catalog lookup.

        # cf story 871/Set S3 configuration in payload.yaml
        store_name = storage_configuration.get_storage_for_specific_product(product_name)
        if not store_name:
            if dpr_process_in.unit:
                store_name = storage_configuration.get_storage_for_unit_section("input_products")
            elif dpr_process_in.pipeline:
                store_name = storage_configuration.get_storage_for_pipeline_section(
                    mapping.get("origin", ""),
                ) or storage_configuration.get_storage_for_pipeline_section("other")
                # TODO: the following line is temporary and for tests only ! Force eveything to s3 !
                # Delete the following line once the things will be clarified with other store_names
                # This is due to the internal discussions, disregard any other store_name but s3
                store_name = "s3"
        if not store_name:
            raise RuntimeError(f"Couldn't find any storage configuration for input product '{product_name}'")

        kind = storage_configuration.get_storage_kind(store_name)
        store_params = deepcopy(storage_configuration.get_store_params(store_name))

        if len(products) == 1:
            # Standard case where each input product has a different name (i.e. single STAC item)
            input_product = products[0]
            stac_item, stac_item_path = resolve_stac_input_path(
                catalog_client,
                input_product.collection_name,
                input_product.item_id,
            )

            # Reuse the resolved STAC item later when derived_from links are built.
            source_item_href = None
            if stac_item is not None:
                source_item_href = stac_item.get_self_href()

            if kind in ("shared_disk", "local_disk"):
                store_params = None

            inputs.append(
                InputProduct(
                    id=mapping["name"],
                    path=stac_item_path,
                    # TODO: The value for this field in the tasktable (from where the unit is built) should be
                    # set to 'file' for the s1 l0 processor, otherwise the processor fails to start.
                    # Verify in the rs-dpr-service tasktable (config/TaskTable_S1_L0_generated_by_rs_python_v1.json)
                    # that in the io section, the type field for input_products (S1ACADUS) is set to 'file'.
                    # To be fixed in future iterations !
                    type=mapping.get("type", "file"),
                    engine=mapping["engine"],
                    reader_params=store_params,
                    source_item_hrefs=[source_item_href] if source_item_href else [],
                ),
            )
        elif isinstance(store_params, StoreParams):
            # Advanced case where several input products share the same name (i.e. several STAC items)
            # Retrieve all paths
            resolved_products = [
                resolve_stac_input_path(
                    catalog_client,
                    product.collection_name,
                    product.item_id,
                )
                for product in products
            ]
            paths = [path for _, path in resolved_products]
            source_item_hrefs = [
                href
                for stac_item, _ in resolved_products
                if stac_item is not None
                if (href := stac_item.get_self_href())
            ]

            # Compute longest common prefix
            common_folder, relative_parts = get_common_and_relative_paths(paths)

            # Add a single InputProduct of type regex listing the provided inputs in the common folder.
            # EOPF only applies the regex and multiplicity of an input of type "regex", whatever the type
            # declared in the tasktable, and passes the reader_params as is to the reader.
            inputs.append(
                InputProduct(
                    id=mapping["name"],
                    path=common_folder,
                    type="regex",
                    engine=mapping["engine"],
                    reader_params=store_params,
                    regex=rf"({'|'.join(relative_parts)})",
                    multiplicity=len(products),
                    source_item_hrefs=source_item_hrefs,
                ),
            )
        else:
            raise RuntimeError(f"Couldn't find any storage configuration for input product '{product_name}'")
    return inputs


def build_output_products(
    unit,
    dpr_process_in: DprProcessIn,
    storage_configuration: StorageConfig,
    owner_id: str,
    bucket_configuration: list[list[str]],
) -> list[OutputProduct]:
    """
    Builds the list of output product configurations for a workflow step.

    Each output product is mapped to an appropriate S3 bucket, determined by
    the owner ID, collection, and product type according to the configuration file.

    The options `write_engine` and `use_obstore` of `dpr_process_in.env.process`, when set, override the `engine`
    and the `use_obstore` writer parameter of the output products that use a zarr writer (`cpm_zarr`, `fast_zarr`).

    Args:
        unit (dict): Workflow unit definition containing output product metadata.
        dpr_process_in (DprProcessIn): Input configuration defining generated outputs.
        storage_configuration (StorageConfig): Storage configuration parameters (S3 credentials, etc.). TODO ! as
        written in the comment from story 800, point 3: About the storage_configuration : for the time being,
        just consider s3 configuration. No credential should be revealed. It is up to CPM to resolve secret.
        owner_id (str): The owner ID for the workflow.
        bucket_configuration (list[list[str]]): Parsed S3 bucket configuration entries.

    Returns:
        list[OutputProduct]: A list of output product configuration objects.

    Raises:
        RuntimeError: If an output mapping or configuration rule cannot be found.
    """

    outputs = []
    logger = get_logger()

    mapping_lookup = {
        p.name: p
        for p in select_generated_products(
            dpr_process_in.generated_product_to_collection_identifier,
            dpr_process_in.instrument_mode,
        )
    }
    process_options = dpr_process_in.env.process

    for mapping in unit.get("output_products", []):
        product_name = mapping["name"]
        if _is_snapshot(mapping):
            if os.path.basename(product_name) != product_name or product_name in ("", ".", ".."):
                raise ValueError(f"Invalid internal output name: {product_name!r}")
            store_name = storage_configuration.get_storage_for_pipeline_section("pipeline_internal")
            if not store_name or storage_configuration.get_storage_kind(store_name) != "shared_disk":
                raise RuntimeError(f"Internal output '{product_name}' requires a pipeline_internal shared_disk storage")
            disk_config = storage_configuration.get_disk_storage(store_name)
            if not disk_config or not disk_config.get("path"):
                raise RuntimeError(f"Shared disk storage '{store_name}' has no path for '{product_name}'")
            outputs.append(
                OutputProduct(
                    id=product_name,
                    path=os.path.join(disk_config["path"], product_name),
                    engine=mapping["engine"],
                    writer_params=StoreParams(**{"mode": "w", **(mapping.get("writer_params") or {})}),
                    reopen_params=mapping.get("reopen_params"),
                    type=mapping.get("type", "file"),
                    final_product=False,
                    autoclean=disk_config.get("autoclean", False),
                ),
            )
            continue

        logger.info(f"Building output section for name: {product_name}")
        output_product = mapping_lookup.get(product_name)

        # Fails ONLY if required mapping is missing
        if not output_product:
            if mapping.get("mandatory", True) is False:
                logger.info(f"Skipping optional output without collection mapping: {product_name}")
                continue
            raise RuntimeError(
                f"Missing mapping in generated_product_to_collection_identifier for task table entry '{product_name}'",
            )

        product_type = output_product.product_type
        # When using * for product_type, the collection name becomes mandatory.
        try:
            output_collection = output_product.target_collection
        except ValueError as err:
            raise RuntimeError(str(err)) from err

        # cf story 871/Set S3 configuration in payload.yaml
        store_name = storage_configuration.get_storage_for_specific_product(product_name)
        if not store_name:
            if dpr_process_in.unit:
                store_name = storage_configuration.get_storage_for_unit_section("output_products")
            elif dpr_process_in.pipeline:
                store_name = storage_configuration.get_storage_for_pipeline_section(
                    mapping.get("origin", ""),
                ) or storage_configuration.get_storage_for_pipeline_section("other")
        if not store_name:
            raise RuntimeError(f"Couldn't find any storage configuration for output product '{product_name}'")

        # The options of the flow environment override the task table, only for the zarr writers
        engine = mapping["engine"]
        if engine in ZARR_WRITE_ENGINES and process_options.write_engine is not None:
            engine = process_options.write_engine.value

        # Determine the output path based on the storage kind
        kind = storage_configuration.get_storage_kind(store_name)
        store_params = deepcopy(storage_configuration.get_store_params(store_name))
        autoclean = None

        # EOPF checks that a file output can be written by its engine from its extension
        extension = ".zarr" if engine in ZARR_WRITE_ENGINES and mapping.get("type", "file") == "file" else ""
        if kind == "obs":
            if store_params and store_params.storage_options:
                store_params.storage_options.max_concurrency = 1
            bucket_name = find_s3_output_bucket(bucket_configuration, owner_id, output_collection, product_type)
            output_path = os.path.join("s3://", bucket_name, owner_id, output_collection, f"{uuid4()}{extension}")
        elif kind in ("shared_disk", "local_disk"):
            disk_config = storage_configuration.get_disk_storage(store_name)
            if disk_config and disk_config.get("path"):
                # One path per output in the folder of the run, as for the internal outputs
                output_path = os.path.join(disk_config["path"], f"{product_name}{extension}")
                autoclean = disk_config.get("autoclean", False)
            else:
                raise RuntimeError(
                    f"Storage '{store_name}' of kind '{kind}' has no storage path configured "
                    f"for output product '{product_name}'",
                )
            store_params = None
        else:
            raise RuntimeError(f"Unknown storage kind '{kind}' for output product '{product_name}'")

        # Default to write mode, allowing explicit task table settings to override it.
        extra_fields = {"mode": "w", **(mapping.get("writer_params") or {})}
        if engine in ZARR_WRITE_ENGINES and process_options.use_obstore is not None:
            extra_fields["use_obstore"] = process_options.use_obstore
        if not store_params:
            store_params = StoreParams(**extra_fields)
        else:
            for key, value in extra_fields.items():
                setattr(store_params, key, value)

        outputs.append(
            OutputProduct(
                id=mapping["name"],
                path=output_path,
                engine=engine,
                writer_params=store_params,
                reopen_params=mapping.get("reopen_params"),
                type=mapping.get("type", "file"),
                # By default, an intermediate product of a pipeline is not published in the catalog
                final_product=mapping.get("final_product", mapping.get("origin") != "pipeline_internal"),
                autoclean=autoclean,
            ),
        )

    return outputs


def get_io(
    unit,
    dpr_process_in: DprProcessIn,
    flow_env: FlowEnv,
    storage_configuration: StorageConfig,
    bucket_configuration: list[list[str]],
) -> tuple[list, list]:
    """
    Builds both input and output product configurations for a given workflow step.

    This function integrates configuration data from:
      - The workflow unit definition ('unit')
      - The DPR process input ('dpr_process_in')
      - The environment and S3 configuration (via 'flow_env' and configmap)

    Args:
        unit (dict): Workflow unit definition containing I/O product configurations.
        dpr_process_in (DprProcessIn): DPR input configuration containing product mappings.
        flow_env (FlowEnv): Environment context holding execution metadata.
        storage_configuration: storage configuration info.
        bucket_configuration: list[list[str]]: Parsed S3 bucket configuration entries.

    Returns:
        tuple[list[InputProduct], list[OutputProduct]]:
            A tuple containing lists of input and output product objects ready for inclusion in a payload schema.

    Raises:
        RuntimeError: If the configuration file cannot be read or an input/output product cannot be resolved.
    """
    catalog_client = flow_env.rs_client.get_catalog_client()
    owner_id = flow_env.owner_id
    unit_process_in = dpr_process_in
    if dpr_process_in.pipeline:
        external_inputs = {
            entry["name"]
            for entry in unit.get("input_products", [])
            if entry.get("origin", "pipeline_input") == "pipeline_input"
        }
        unit_process_in = dpr_process_in.model_copy(
            update={"input_products": [p for p in dpr_process_in.input_products if p.name in external_inputs]},
        )
    inputs = build_input_products(unit, unit_process_in, storage_configuration, catalog_client)
    outputs = build_output_products(unit, dpr_process_in, storage_configuration, owner_id, bucket_configuration)

    return inputs, outputs


def adf_payload_ids(adfs: list[tuple[str, str, str]]) -> dict[str, list[tuple[str, str, str]]]:
    """
    Give a payload identifier to each ADF.

    EOPF accepts a single path per ADF, without regex. When several files share the same ADF name
    (e.g. the ETAD of each input SLC), each file is given its own identifier: the name suffixed
    with its 1-based position in the sorted paths (e.g. ETAD_1, ETAD_2). The processors look up
    these ADFs by name prefix.

    Returns:
        dict: For each ADF name, the list of (payload identifier, adfs type, path) tuples.
    """
    grouped_adfs: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for adf_id, adfs_type, path in adfs:
        grouped_adfs[adf_id].append((path, adfs_type))

    result: dict[str, list[tuple[str, str, str]]] = {}
    for adf_id, entries in grouped_adfs.items():
        if len(entries) == 1:
            result[adf_id] = [(adf_id, entries[0][1], entries[0][0])]
        else:
            result[adf_id] = [
                (f"{adf_id}_{index}", adfs_type, path) for index, (path, adfs_type) in enumerate(sorted(entries), 1)
            ]
    return result


def _expand_workflow_adfs(workflow_steps: list[WorkflowStep], adfs: list[tuple[str, str, str]]) -> None:
    """Map the ADFs split into several payload identifiers (see adf_payload_ids) in the workflow steps."""
    split_ids = {
        adf_id: [payload_id for payload_id, _, _ in entries]
        for adf_id, entries in adf_payload_ids(adfs).items()
        if len(entries) > 1
    }
    for workflow_step in workflow_steps:
        if not workflow_step.adfs:
            continue
        step_adfs: dict[str, str] = {}
        for unit_name, adf_id in workflow_step.adfs.items():
            if adf_id in split_ids:
                step_adfs.update({payload_id: payload_id for payload_id in split_ids[adf_id]})
            else:
                step_adfs[unit_name] = adf_id
        workflow_step.adfs = step_adfs


def build_adfs(
    storage_configuration: StorageConfig,
    adfs: list[tuple[str, str, str]],
) -> list[AdfConfig]:
    """
    Build a list of AdfConfig objects from input ADF definitions.

    Each path gives its own AdfConfig. When several paths share the same ADF name, their identifiers
    are suffixed with an index (see adf_payload_ids).

    Args:
        storage_configuration (StorageConfig): Configuration object used to
            retrieve default storage parameters.
        adfs (list[tuple[str, str, str]]): List of (adf_id, adfs_type, path) tuples. The EarthDataHub API key is
            injected in the EarthDataHub paths, from the EDH_API_KEY env var.

    Returns:
        list[AdfConfig]: List of constructed AdfConfig objects, one per path.
    """
    result = []
    adfs_name = storage_configuration.default_adfs_storage
    for entries in adf_payload_ids(adfs).values():
        for adfs_id, adfs_type, path in entries:
            store_params = deepcopy(storage_configuration.get_store_params(adfs_name))
            if adfs_type == "folder" and not path.rstrip("/").lower().endswith(".zarr"):
                # A trailing "/" means the path is already the folder (see adf_product_root), else take its parent
                path = path.rstrip("/") if path.endswith("/") else os.path.dirname(path)
            # Inject EarthDataHub API Key in path, as per documentation at
            # https://earthdatahub.destine.eu/collections/copernicus-dem/datasets/GLO-30
            adf_path: str | SecretStr = path
            if (edh_api_key := os.getenv(EDH_API_KEY_ENV_VAR)) and path.startswith(f"https://{DATA_EDH_DOMAIN}/"):
                adf_path = SecretStr(
                    path.replace(DATA_EDH_DOMAIN, f"edh:{edh_api_key}@api.earthdatahub.destine.eu"),
                )
            result.append(AdfConfig(id=adfs_id, path=adf_path, adf_params=store_params))

    return result


@task(name="Generate payload file")
def generate_payload(  # pylint: disable=unused-argument
    flow_env: FlowEnv,
    unit_list: list[dict],
    adfs: list[tuple[str, str, str]],
    dpr_process_in: DprProcessIn,
    external_modules: list[dict[str, str]] | None = None,
) -> PayloadSchema:
    """
    Assembles and generates a payload schema for a DPR (Data Processing Request) job.

    This Prefect task builds the payload definition dynamically based on the provided
    workflow units, auxiliary data files, and input configuration. It produces a
    PayloadSchema object compatible with RS-Server DPR jobs.

    Args:
        env (FlowEnv): Environment configuration for the Prefect flow, including
            credentials, tracing, and runtime context.
        unit_list (list[dict]): List of workflow unit definitions containing I/O
            specifications and processing parameters.
        adfs (list[tuple[str, str, str]]): List of auxiliary item
            tuples, where each tuple includes the adfs name, the adfs type and the s3 storage path.
        dpr_process_in (DprProcessIn): DPR input process definition containing
            product paths and parameters.

    Returns:
        dict: A dictionary representation of the generated PayloadSchema.

    Raises:
        ValueError: If a required key is missing in one of the unit definitions.
        Exception: For any unexpected error during payload assembly.
    """

    # TODO: should be moved to dpr_client.py and it should call dpr_client.py::update_configuration
    logger = get_logger()
    # Init flow environment and opentelemetry span
    # flow_env = FlowEnv(dpr_process_in.env)
    # with flow_env.start_span(__name__, "generate-payload"):
    # the values should be name of the secrets, and not the values of these secrets.
    # it's up to the processor to retrieve the values at the running time

    logger.info(f"🚧 Starting payload generation for DPR processor '{dpr_process_in.processor_name}'")
    logger.info("Loading storage configuration template from file")
    secrets = Secret.load(
        prefect_utils.format_env_user(prefect_utils.BLOCK_NAME_ENV_USER, flow_env.owner_id),
    ).get()  # type: ignore[union-attr]
    storage_configuration = StorageConfig(secrets, logger, job_identifier=dpr_process_in.job_identifier)
    logger.info("Loading bucket configuration from rs-osam endpoint")
    bucket_configuration = fetch_csv_from_endpoint(os.environ["RSPY_HOST_OSAM"] + "/internal/configuration")

    payload = build_payload(
        flow_env,
        unit_list,
        adfs,
        dpr_process_in,
        storage_configuration,
        bucket_configuration,
        external_modules=external_modules,
    )
    return payload


def _legacy_chunk_sort_key(unit: dict, *, owner: str) -> tuple[bool, str]:
    """Order legacy chunk candidates by owning module and unit name."""
    return owner not in unit.get("module", ""), unit["name"]


def _legacy_s3_chunk_parameters(unit_list: list[dict]) -> dict:
    """Read defaults from legacy S3 PU definitions, including inactive PUs.

    Prefer the owning PU over per-step overrides, independently of list order.
    Modern tables declare these defaults once in pipeline.parameters instead.
    """
    defaults = {}
    for key, owner in (("cadu_chunk_size", "cadu_processing"), ("isp_chunk_size", "merge_and_consolidation")):
        candidates = [unit for unit in unit_list if isinstance((unit.get("parameters") or {}).get(key), dict)]
        candidates.sort(key=partial(_legacy_chunk_sort_key, owner=owner))
        if candidates:
            source = candidates[0]
            defaults[key] = deepcopy(source["parameters"][key])
            get_logger().debug("S3 chunk default %s supplied by %s", key, source["name"])
    return defaults


def run_temporary_folder(temporary_folder: str | None, job_identifier: UUID, attempt_identifier: UUID) -> str | None:
    """
    Return the temporary folder of the processor for a run: a folder of the run in the given temporary folder, if it
    is on a disk, that the flow deletes after the run, else the given temporary folder.

    CPM creates its temporary folder (eoptmp-<uuid>) in the temporary folder of the payload, where the processors
    write their intermediate data, e.g. the working directory of S1 ARD (tens of GiB per run). CPM is supposed to
    delete it at the end of the run, but it never does since CPM 3.0.0 (the triggering__clean_temporary parameter
    disables the cleaning instead of enabling it): the flow deletes it instead.
    """
    if not temporary_folder or urlparse(temporary_folder).scheme.lower() not in ("", "file"):
        return temporary_folder
    return os.path.join(temporary_folder, str(job_identifier), RUN_TEMPORARY_FOLDER, str(attempt_identifier))


def _resolve_temporary_path(
    step: WorkflowStep,
    storage_configuration: StorageConfig,
    attempt_identifier: UUID,
) -> str | None:
    """Route an explicit temporary_path to the shared disk directory for this run."""
    if step.parameters is None or "temporary_path" not in step.parameters:
        return None
    store_name = storage_configuration.get_storage_for_pipeline_section("other")
    disk = (
        storage_configuration.get_disk_storage(store_name)
        if store_name and storage_configuration.get_storage_kind(store_name) == "shared_disk"
        else None
    )
    if not disk or not os.path.isabs(disk["path"]):
        raise RuntimeError(
            f"Step '{step.name}' uses temporary_path and requires an absolute shared_disk path "
            "in storage configuration section 'product.default.pipeline: other'",
        )
    path = os.path.join(disk["path"], "workflow-temporary", str(attempt_identifier))
    step.parameters = {**step.parameters, "temporary_path": path}
    return path if disk.get("autoclean") else None


def build_payload(  # pylint: disable=too-many-arguments, too-many-positional-arguments, too-many-locals
    flow_env: FlowEnv,
    unit_list: list[dict],
    adfs: list[tuple[str, str, str]],
    dpr_process_in: DprProcessIn,
    storage_configuration: StorageConfig,
    bucket_configuration: list[list[str]],
    external_modules: list[dict[str, str]] | None = None,
) -> PayloadSchema:
    """
    Builds the payload schema from already loaded storage and bucket configurations.

    This function does not depend on a Prefect run context, so it can be called outside
    of Prefect (see scripts/generate_payload_standalone.py).

    Args:
        flow_env (FlowEnv): any object providing the 'owner_id' and 'rs_client' attributes
            (the rs_client is only used to retrieve the input products STAC items from the catalog).
        unit_list (list[dict]): List of workflow unit definitions.
        adfs (list[tuple[str, str, str]]): List of (adfs name, adfs type, storage path) tuples.
        dpr_process_in (DprProcessIn): DPR input process definition.
        storage_configuration (StorageConfig): Storage configuration.
        bucket_configuration (list[list[str]]): Output bucket configuration rows.
        external_modules: Optional list of external modules.

    Returns:
        PayloadSchema: the generated payload.
    """
    logger = get_logger()
    logger.info("Building workflow and I/O sections")
    workflow_steps = []
    io_config = IOConfig()
    selected_output_names = {
        product.name
        for product in select_generated_products(
            dpr_process_in.generated_product_to_collection_identifier,
            dpr_process_in.instrument_mode,
        )
    }
    available_input_names = {product.name for product in dpr_process_in.input_products}
    common_chunk_parameters = (
        _legacy_s3_chunk_parameters(unit_list) if dpr_process_in.processor_name == DprProcessor.S3L0 else {}
    )
    seen_inputs: set[str] = set()
    seen_outputs: dict[str, OutputProduct] = {}
    attempt_identifier = uuid4()
    autoclean_workflow_temporary_paths: set[str] = set()
    for unit in unit_list:
        try:
            workflow_steps.append(
                build_workflow_step(
                    unit,
                    selected_output_names,
                    available_input_names=available_input_names,
                ),
            )
            if common_chunk_parameters:
                workflow_steps[-1].parameters = deepcopy(
                    {
                        **common_chunk_parameters,
                        **(workflow_steps[-1].parameters or {}),
                    },
                )
            if not workflow_steps[-1].active:
                # EOPF skips this PU; its I/O must not be resolved or published.
                continue
            temporary_path = _resolve_temporary_path(workflow_steps[-1], storage_configuration, attempt_identifier)
            if temporary_path:
                autoclean_workflow_temporary_paths.add(temporary_path)
            input_products, output_products = get_io(
                unit,
                dpr_process_in,
                flow_env,
                storage_configuration,
                bucket_configuration,
            )
            for product in input_products:
                if product.id not in seen_inputs:
                    io_config.input_products.append(product)
                    seen_inputs.add(product.id)
            for product in output_products:
                if product.id in seen_outputs:
                    # A shared destination can hold intermediate and final outputs.
                    existing = seen_outputs[product.id]
                    existing.final_product = bool(existing.final_product or product.final_product)
                else:
                    io_config.output_products.append(product)
                    seen_outputs[product.id] = product
        except KeyError as ke:
            raise ValueError(f"Key {ke} not found in unit list") from ke

    logger.info("Building ADFs section")
    io_config.adfs = build_adfs(storage_configuration, adfs)
    _expand_workflow_adfs(workflow_steps, adfs)

    # Sort lists by ids
    for _type in "input_products", "output_products", "adfs":
        getattr(io_config, _type).sort(key=lambda product: product.id)

    # Add the logging and config files for l0 and s1 / s3 configurations. These configurations
    # are hardcoded in the l0 eopf dask worker image. The path where these files are stored is given
    # by the env var PAYLOAD_CONFIG_FILES
    triggering__use_basic_logging = True
    logging = None
    adf_l0cfg = ""
    if dpr_process_in.processor_name in (DprProcessor.S1L0, DprProcessor.S3L0):
        triggering__use_basic_logging = False
        logging = ["/opt/dask-l0/logging_config.yaml"]
        match dpr_process_in.processor_name:
            case DprProcessor.S1L0:
                adf_l0cfg = "/opt/dask-l0/s1_adf_l0cfg.json"
            case DprProcessor.S3L0:
                adf_l0cfg = "/opt/dask-l0/s3_adf_l0cfg.json"

    # Save the config file only for L0 processors that define it.
    if adf_l0cfg:
        io_config.adfs.append(AdfConfig(id="adf_l0cfg", path=adf_l0cfg))
        for workflow_step in workflow_steps:
            if workflow_step.adfs is None:
                workflow_step.adfs = {}
            workflow_step.adfs["adf_l0cfg"] = "adf_l0cfg"

    # Build the full payload using the schema
    # NOTE: The dask context is not built here, it will be updated by the dpr_service
    logger.info("Building the payload")
    temp_folder_s3_secret = (
        "s3" if dpr_process_in.temporary_folder and dpr_process_in.temporary_folder.startswith("s3://") else None
    )
    temporary_folder = run_temporary_folder(
        dpr_process_in.temporary_folder,
        storage_configuration.job_identifier,
        attempt_identifier,
    )
    processor_name = (
        dpr_process_in.processor_name.value
        if hasattr(dpr_process_in.processor_name, "value")
        else dpr_process_in.processor_name
    )
    is_olci_processor = processor_name in (DprProcessor.S3L1OLCI.value, DprProcessor.S3L2OLCI.value)
    payload = PayloadSchema(
        temporary_job_id=storage_configuration.job_identifier,
        temporary_attempt_id=attempt_identifier,
        autoclean_workflow_temporary_paths=sorted(autoclean_workflow_temporary_paths),
        # add some default params, as stated in a comment from jira (stories 800/1050)
        general_configuration=GeneralConfiguration(
            logging__progress_level=dpr_process_in.env.logging_level.value,
            logging__level=dpr_process_in.env.logging_level.value,
            triggering__use_basic_logging=triggering__use_basic_logging,
            triggering__temporary_shared=dpr_process_in.temporary_shared,
            triggering__stage_s3_outputs=dpr_process_in.triggering__stage_s3_outputs,
            triggering__stage_s3_temporary_prefix=dpr_process_in.triggering__stage_s3_temporary_prefix,
            triggering__stage_s3_outputs_min_size=dpr_process_in.triggering__stage_s3_outputs_min_size,
            triggering__stage_s3_memory_fit_safety_ratio=dpr_process_in.triggering__stage_s3_memory_fit_safety_ratio,
            triggering__stage_s3_upload_max_concurrency=(
                dpr_process_in.env.process.triggering__stage_s3_upload_max_concurrency
            ),
            triggering__use_datatree=True if is_olci_processor else None,
            triggering__use_default_filename=True if is_olci_processor else None,
            dask_utils__timeout=dpr_process_in.dask_task_timeout,
            temporary__folder=temporary_folder,
            temporary__folder_s3_secret=temp_folder_s3_secret,
            temporary__folder_local=dpr_process_in.temporary_folder_local,
            autoclean_temporary_folder=temporary_folder != dpr_process_in.temporary_folder,
        ),
        external_modules=(
            [ExternalModule.model_validate(module) for module in external_modules]
            if external_modules is not None
            else None
        ),
        workflow=workflow_steps,
        io=io_config,  # type: ignore
        # The dask context_managers section is built in the dpr_service
        # context_managers=context_managers,
        logging=logging,
        # S3 workflow constructors read mission configuration before ADFs are opened.
        config=[adf_l0cfg] if dpr_process_in.processor_name == DprProcessor.S3L0 else None,
        secret=["secrets.json"] if temp_folder_s3_secret else None,
    )
    logger.debug(f"Generated payload: \n {payload}")
    return payload
