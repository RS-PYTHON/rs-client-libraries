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

"""Prefect flows and tasks for on-demand processing"""

# pylint: disable=W0101  # ignore 'unreachable code' (temporar)

import json
import os
import re
from contextvars import ContextVar
from copy import deepcopy
from os import path as osp
from typing import Any, cast
from urllib.parse import urlsplit, urlunsplit

import jsonschema
import yaml
from prefect import flow, task
from prefect.artifacts import acreate_markdown_artifact
from prefect.futures import PrefectFuture
from pystac import Item, ItemCollection

from rs_client.ogcapi.dpr_client import ClusterInfo
from rs_client.rs_client import RsClient
from rs_client.stac.catalog_client import CatalogClient
from rs_common import prefect_utils
from rs_workflows import aux_flow, catalog_flow
from rs_workflows.dpr_flow import run_processor
from rs_workflows.flow_utils import (
    AuxiliarySource,
    DprProcessIn,
    FlowEnv,
    FlowInputProduct,
    RetryConfig,
    select_generated_products,
)
from rs_workflows.payload_builder import (
    build_cql2_json,
    build_unit_list,
    get_io_entries,
    replace_external_variables,
)
from rs_workflows.payload_generator import (
    adf_payload_ids,
    generate_payload,
    resolve_stac_input_path,
)
from rs_workflows.payload_template import PayloadSchema
from rs_workflows.utils.prefect import get_logger
from rs_workflows.utils.utils import (
    adf_product_root,
    build_output_lineage,
    get_archived_item_indexes,
    search_by_name,
    zarr_store_root,
)

# Path of the items of the RS-Server catalog, whatever its host: /catalog/collections/<owner>:<collection>/items/<id>
CATALOG_PATH_PREFIX = "/catalog/"

SPECIFIC_INPUT_PATTERN = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*)\.([a-zA-Z_][a-zA-Z0-9_]*)\}")

TASK_TABLE_SCHEMA = osp.realpath(osp.join(osp.dirname(__file__), "../config/TaskTable.schema.json"))

# HACK for S1-ARD: folder of the REFERENCE_DB given to the processor by the S1 ARD flows (s1_ard module), where the
# reference pipeline writes it, or where the other pipelines read it, see build_and_generate_payload().
# Declared here and not in the s1_ard module, that imports this module.
S1ARD_REFERENCE_DB_PATH: ContextVar[str | None] = ContextVar("s1ard_reference_db_path", default=None)
# HACK for S1-ARD: STAC item of the REFERENCE_DB read by the processor, from which its products are derived. None for
# the reference pipeline, that writes the REFERENCE_DB.
S1ARD_REFERENCE_DB_ITEM: ContextVar[Item | None] = ContextVar("s1ard_reference_db_item", default=None)


def build_dask_dashboard_url_message(cluster_instance: str | None) -> str:
    """Build the Dask dashboard log message from the configured public gateway endpoint."""
    public_base = os.getenv("DASK_GATEWAY_PUBLIC", "")

    if not public_base or not cluster_instance:
        return "Dask cluster dashboard URL is unavailable"

    dashboard_url = f"{public_base.rstrip('/')}/clusters/{cluster_instance}/status"
    return f"Dask cluster dashboard URL: {dashboard_url}"


def select_aux_collection_and_source(
    dpr_input: DprProcessIn,
    product_type: str,
) -> tuple[str, AuxiliarySource, list[str] | None]:
    """
    Resolve the catalog collection identifier and STAC source for a requested AUX product type.

    The selection logic mirrors the previous inline implementation used by
    ``process_input_adfs``:
    - prefer the collection explicitly mapped to the requested ``product_type``
    - otherwise fall back to the wildcard mapping (``*``) when present, except a wildcard mapping to the
      EarthDataHub for a named product type: the EarthDataHub is only searched by item ID (e.g. the Copernicus
      DEM, searched without product type) and rejects the CQL2 filters of the other ADFS queries
    - otherwise derive the default convention-based collection name from the
      satellite and product type

    Keeping this lookup in a dedicated helper makes the fallback chain easier to
    read and test independently from the staging flow logic.
    """
    default_aux_collection = f"{dpr_input.satellite}-aux-{product_type}"
    return next(
        (
            (p.collection_name, p.source, p.selected_assets)
            for p in dpr_input.auxiliary_product_to_collection_identifier
            if p.product_type == product_type
        ),
        next(
            (
                (p.collection_name, p.source, p.selected_assets)
                for p in dpr_input.auxiliary_product_to_collection_identifier
                if p.product_type == "*" and (product_type == "*" or p.source != AuxiliarySource.EARTHDATAHUB)
            ),
            (
                default_aux_collection,
                AuxiliarySource.AUXIP,
                None,
            ),
        ),
    )


def render_aux_cql2(
    alternative: dict[str, Any],
    task_table: dict[str, Any],
    specific_input_product: tuple[str | None, Item | None] = (None, None),
    input_adfs_name: str | None = None,
) -> tuple[dict, dict[str, Any]]:
    """
    Render the STAC/CQL2 request of one ADFS alternative from the task table queries.

    Placeholders such as ``{input_name.property}`` are resolved from the properties of the
    STAC item of the specific input product (ADFS multiplicity 'one_per_input').

    Returns:
        tuple[dict, dict]: the rendered STAC/CQL2 request and the resolved query parameters.
    """
    name = alternative["query"]["name"]
    specific_input_name, stac_item = specific_input_product
    parameters = {
        k: (
            stac_item.properties.get(m.group(2), v)
            if stac_item
            and isinstance(v, str)
            and (m := SPECIFIC_INPUT_PATTERN.match(v))
            and m.group(1) == specific_input_name
            else v
        )
        for k, v in deepcopy(alternative["query"]["parameters"]).items()
    }
    query = next(q for q in task_table["queries"] if q["name"] == name)
    invalid_parameters = [
        parameter
        for parameter in query.get("parameters", [])
        if (value := parameters.get(parameter)) is None
        or (
            isinstance(value, str)
            and value.strip().casefold() in {"", "none", "null", "undefined", "nil", "nan", "n/a"}
        )
    ]
    if invalid_parameters:
        invalid_values = ", ".join(
            f"property '{parameter}' with value {parameters.get(parameter)!r}" for parameter in invalid_parameters
        )
        adf_context = f" for ADF input '{input_adfs_name}'" if input_adfs_name else ""
        raise ValueError(
            f"Invalid filter{adf_context} using query '{name}': {invalid_values}.",
        )

    return build_cql2_json(query, parameters), parameters


async def _build_aux_request(
    alternative,
    input_adfs,
    dpr_input: DprProcessIn,
    task_table: dict[str, Any],
    specific_input_product: tuple[str | None, Item | None] = (None, None),
) -> tuple[dict, str, int, AuxiliarySource, list[str] | None]:
    """
    Build the AUX request data for a single ADFS alternative.

    For one alternative definition taken from the task table input, this helper:
    - extracts the timeout, query name and query parameters
    - renders the final STAC/CQL2 payload with placeholders resolved
    - stores the generated CQL2 filter as a Prefect artifact for observability
    - resolves the target AUX catalog collection for the requested product type

    The returned tuple contains everything needed by the staging call:
    ``(aux_cql2, collection, timeout, source, selected_assets)``.
    """
    logger = get_logger()
    timeout = alternative["timeout_seconds"]  # pylint: disable = unused-variable
    aux_cql2, parameters = render_aux_cql2(alternative, task_table, specific_input_product, input_adfs["name"])

    md = "# AUX CQL2 filter \n\n```json\n" + json.dumps(aux_cql2, indent=2) + "\n```"
    artifact_key_name: str = "aux-cql2-filter"
    await acreate_markdown_artifact(key=artifact_key_name, markdown=md, description="AUX CQL2 filter")
    logger.info(f"📌 Artifact named '{artifact_key_name}' has been linked to this flow.")

    product_type = parameters.get("product_type", "*")
    collection, source, selected_assets = select_aux_collection_and_source(dpr_input, product_type)
    get_logger().info(
        f"🚧 Prepared AUX request for input {input_adfs['name']} "
        f"using source {source} and collection {collection}:🧹 {aux_cql2}",
    )
    return aux_cql2, collection, timeout if timeout else -1, source, selected_assets


async def _normalize_archived_aux_items(item_collection: ItemCollection, dpr_input: DprProcessIn) -> ItemCollection:
    """
    Normalize archived AUX items and persist the updated metadata to the catalog.

    When staged AUX items still point to archived content, this helper:
    - finds the affected items in the collection
    - submits one normalization task per archived item
    - waits for all normalization results
    - replaces the corresponding items in the in-memory collection
    - updates the catalog so the stored STAC item reflects the new asset hrefs

    If no archived assets are present, the original collection is returned
    unchanged.
    """
    logger = get_logger()
    archived_indexes = get_archived_item_indexes(item_collection)

    if not archived_indexes:
        return item_collection

    tasks = []
    for idx in archived_indexes:
        aux_item = item_collection.items[idx]
        logger.info(
            "The following staged ADFS asset is archived/compressed "
            f"{aux_item.to_dict()}. Starting normalization task",
        )
        tasks.append(aux_flow.aux_unzip_decompress_task.submit(aux_item))

    results = [task.result() for task in tasks]

    try:
        flow_env = FlowEnv(dpr_input.env)
        catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
        for idx, new_item in zip(archived_indexes, results):
            logger.debug(f"Results after processing ADFS assets: {new_item.to_dict()}")  # type: ignore
            item_collection.items[idx] = new_item
            catalog_client.update_item(new_item)  # type: ignore[arg-type]
    except Exception as err:
        raise RuntimeError(
            "Error while trying to update the item collection with the uncompressed/unzipped items. "
            "This error is likely due to a failure in the aux_unzip_decompress_task. "
            "Check previous logs for more details.",
        ) from err

    return item_collection


async def _stage_input_adfs_alternative(
    alternative,
    input_adfs: dict[str, Any],
    dpr_input: DprProcessIn,
    task_table: dict[str, Any],
    specific_input_product: tuple[str | None, Item | None] = (None, None),
    staging_retries: int = 3,
    staging_retry_delay: int = 60,
) -> tuple[str, str, tuple[bool, ItemCollection]] | None:
    """
    Stage one ADFS alternative and normalize archived outputs when needed.

    This helper encapsulates the "happy path" for a single alternative:
    1. build the final AUX request and resolve the target collection
    2. stage matching AUX items with the configured retry policy
    3. if the staged assets are still archived, normalize them and update the catalog
    4. return the same tuple shape expected by the caller

    It returns ``None`` when the staging flow succeeds technically but produces
    no item collection for the current alternative, allowing the caller to try
    the next alternative in order.
    """
    logger = get_logger()
    aux_cql2, collection, timeout, source, selected_assets = await _build_aux_request(
        alternative,
        input_adfs,
        dpr_input,
        task_table,
        specific_input_product,
    )
    logger.info(f"Selected ADFS collection {collection} for ADFS {input_adfs['name']}")

    aux_status: bool
    aux_items: ItemCollection | None
    aux_status, aux_items = (
        aux_flow.aux_staging_task.with_options(
            retries=staging_retries,
            retry_delay_seconds=staging_retry_delay,
        )
        .submit(dpr_input.env, aux_cql2, collection, timeout, source, selected_assets)
        .result()  # type: ignore
    )

    if not aux_items:
        return None

    for aux_item in aux_items:
        logger.info(f"Staged ADFS: {aux_item}")

    item_collection = await _normalize_archived_aux_items(aux_items, dpr_input)

    logger.info(f"Finished processing input ADFS, ItemCollection size: {len(item_collection.items)}")
    logger.debug(f"Finished processing input ADFS, ItemCollection: {item_collection.to_dict()}")

    return input_adfs["name"], input_adfs["type"], (aux_status, item_collection)


@task(name="Process input ADFS")
async def process_input_adfs(
    input_adfs: dict[str, Any],
    dpr_input: DprProcessIn,
    task_table: dict[str, Any],
    specific_input_product: tuple[str | None, Item | None] = (None, None),
    staging_retries: int = 3,
    staging_retry_delay: int = 60,
) -> tuple[str, str, tuple[bool, ItemCollection]] | None:
    """
    Stage the ADFS inputs described in the task table for one processing unit input.

    The task iterates through the ordered alternatives defined for a given ADFS
    input and stops at the first alternative that produces staged items. An
    alternative that fails is skipped: its error is raised only if no other
    alternative produces staged items.

    For each alternative, the task:
    - builds the final AUX CQL2 request from the task table definition
    - resolves the target AUX collection identifier
    - runs AUX staging with retries
    - normalizes archived outputs when the staged assets still point to
      compressed archives
    - updates the catalog entries after normalization so downstream payload
      generation sees the final asset hrefs

    Returns:
        tuple[str, str, tuple[bool, ItemCollection]]:
            The input ADFS name and type together with the original staging status/item
            collection tuple shape expected by downstream code, or None if no alternative returned
            staged data for a non-mandatory ADFS.

    Raises:
        RuntimeError:
            If no alternative returns staged data for a mandatory ADFS, or if the task table content
            cannot be read as expected.
        Exception:
            The error of the first failed alternative, if no other alternative returns staged data.
    """
    logger = get_logger()
    logger.info(f"🚧 Starting processing input ADFS for {input_adfs}")
    try:
        # The error of the first failed alternative, raised if no other alternative returns staged data
        first_error: Exception | None = None
        # For each "alternative" ( get it following the "order" )
        for alternative in input_adfs.get("alternatives", []):
            try:
                result = await _stage_input_adfs_alternative(
                    alternative,
                    input_adfs,
                    dpr_input,
                    task_table,
                    specific_input_product,
                    staging_retries,
                    staging_retry_delay,
                )
            except KeyError:
                raise
            except Exception as error:  # pylint: disable=broad-exception-caught
                # Try the next alternative: e.g. the search of one product type fails, the next one is found
                logger.warning(
                    f"⚠️ Alternative {alternative.get('order')} of the adfs input {input_adfs['name']} failed, "
                    f"trying the next one: {error}",
                )
                first_error = first_error or error
                continue
            if result is not None:
                return result

        if first_error is not None:
            raise first_error

        if not input_adfs.get("mandatory", True):
            logger.warning(f"⚠️ Searching for optional adfs input {input_adfs['name']} did not return any result")
            return None
        raise RuntimeError(f"Searching for adfs input {input_adfs['name']} did not return any result")

    except KeyError as kerr:
        raise RuntimeError(
            f"Unable to read / process tasktable and build cql2-json for: {json.dumps(input_adfs)}",
        ) from kerr


def resolve_specific_input_product_stac_items(
    input_adfs: dict[str, Any],
    task_table: dict[str, Any],
    unit: dict[str, Any],
    provided_input_products: list[FlowInputProduct],
    rs_client: RsClient,
) -> tuple[str, list[Item]] | tuple[None, list[None]]:
    """
    Resolve the STAC items of the input products an ADFS depends on, for the ADFS multiplicity 'one_per_input'.

    Returns:
        The name of the referenced input product and the STAC items of the provided input products matching
        its regex. If the ADFS multiplicity is not 'one_per_input', (None, [None]) is returned so the ADFS
        is staged once.
    """
    input_adfs_io = search_by_name(get_io_entries(task_table, "adfs"), input_adfs["name"])
    if input_adfs_io.get("folder_multiplicity", None) == "one_per_input":
        logger = get_logger()
        input_product_names: set[str] = {product["name"] for product in unit["input_products"]}
        referenced_input_product_names = {
            match.group(1)
            for alt in input_adfs_io.get("alternatives", [])
            for value in alt.get("query", {}).get("parameters", {}).values()
            if isinstance(value, str)
            for match in [re.fullmatch(r"\{([^\.}]+)\.[^}]+\}", value)]
            if match and match.group(1) in input_product_names
        }
        if len(referenced_input_product_names) != 1:
            raise ValueError(
                f"ADFS multiplicy 'one_per_input' shall refer to a single input product, "
                f"found '{referenced_input_product_names}'",
            )
        referenced_input_product_name = next(iter(referenced_input_product_names))
        logger.info(f"ADFS multiplicity 'one_per_input' refers to input '{referenced_input_product_name}'")
        input_product_io: dict[str, Any] = search_by_name(
            get_io_entries(task_table, "input"),
            referenced_input_product_name,
        )
        input_product_regex: str = input_product_io.get("reader_params", {}).get("regex", None)
        if not input_product_regex:
            logger.warning(
                f"⚠️ Input product '{referenced_input_product_name}' should define a regex "
                "to perform reliable discrimination",
            )
        result = []
        catalog_client: CatalogClient = rs_client.get_catalog_client()
        for input_product in provided_input_products:
            stac_item, first_asset_path = resolve_stac_input_path(
                catalog_client,
                input_product.collection_name,
                input_product.item_id,
            )
            if not first_asset_path:
                continue
            # Check that first asset path matches input product regex
            if input_product_regex:
                logger.info(f"Checking asset path '{first_asset_path}' against regex '{input_product_regex}'")
                if not re.fullmatch(input_product_regex, first_asset_path):
                    logger.debug(f"Ignore path {first_asset_path} as it doesn't match regex '{input_product_regex}'")
                    continue
            else:
                logger.warning(f"Adding asset '{first_asset_path}' without regex validation")
            result.append(stac_item)
        if not result:
            logger.error(f"❌ Found no STAC item with assets matching the regex '{input_product_regex}'")
        return referenced_input_product_name, result
    return None, [None]


@flow(name="process-generic")
async def dpr_processing(
    dpr_input: DprProcessIn,
    retry_config: RetryConfig = RetryConfig(),  # type: ignore
) -> list[dict[str, Any]]:
    """
    Prefect flow for dpr-process.

    Args:
        dpr_input: Input parameters for executing this flow
        retry_config: Staging retry config
    """
    logger = get_logger()
    logger.info(f"Starting the DPR processing flow with processor: {dpr_input.processor_name}")
    # Init flow environment and opentelemetry span
    flow_env = FlowEnv(dpr_input.env)

    with flow_env.start_span(__name__, "dpr-processing"):

        # Check the output collections first, to report a configuration error before staging or processing anything
        await catalog_flow.check_collections_exist(
            flow_env,
            catalog_flow.get_generated_product_collections(dpr_input.generated_product_to_collection_identifier),
        )

        cluster_info = ClusterInfo(
            jupyter_token=os.environ["JUPYTERHUB_API_TOKEN"],
            dask_gateway_address=os.environ["DASK_GATEWAY_ADDRESS"],
            cluster_label=dpr_input.dask_cluster_label,
            cluster_instance=dpr_input.dask_cluster_instance or "",
        )

        # read tasktable and construct list of processing units
        task_table: dict[str, Any] = flow_env.rs_client.get_dpr_client().get_process(
            dpr_input.processor_name,
            cluster_info,
        )

        # Persist the full task table as a Prefect artifact for later investigation.
        md = "# Task table\n\n```json\n" + json.dumps(task_table, indent=2) + "\n```"
        artifact_key_name: str = "dpr-task-table"
        await acreate_markdown_artifact(key=artifact_key_name, markdown=md, description="DPR task table")
        logger.info(f"📌 Artifact named '{artifact_key_name}' has been linked to this flow.")
        # Log the public Dask dashboard URL when the flow input provides the cluster instance.
        logger.info(build_dask_dashboard_url_message(cluster_info.cluster_instance))

        # Build and generate the payload file
        payload_task, source_items = build_and_generate_payload(
            logger,
            flow_env,
            task_table,
            dpr_input,
            retry_config,
        )
        generated_payload_res = payload_task.result()

        # Build lineage from the exact workflow that will be executed.
        lineage = build_output_lineage(generated_payload_res)
        # Reuse links resolved during payload generation; do not query the catalog again.
        if generated_payload_res.io:
            for input_product in generated_payload_res.io.input_products:
                source_items.setdefault(input_product.id, []).extend(input_product.source_item_hrefs)
        # create the generated payload as a dictionary, as it will be used for
        # the prefect artifact. the SecretStr will be masked here
        generated_payload_res_as_dict = generated_payload_res.dump()
        # create the YAML string first (synchronous). This will be used for writing both the artifact as well
        # as the tmp file
        # md = "# Payload file\n\n```json\n" + json.dumps(generated_payload_res_as_dict, indent=2) + "\n```"
        yaml_str = yaml.dump(generated_payload_res_as_dict, default_flow_style=False, sort_keys=False)
        # Write the payload as prefect artifact
        pretty_markdown = f"```yaml\n{yaml_str}\n```"
        artifact_key_name = "dpr-payload"
        await acreate_markdown_artifact(
            key=artifact_key_name,
            markdown=pretty_markdown,
            description="DPR Payload file",
        )
        logger.info(f"📌 Artifact named '{artifact_key_name}' has been linked to this flow.")

        # re-create the generated payload as a dictionary, as it will be used for
        # the payload file to upload to S3. here, the secrets are revealed
        generated_payload_res_with_secrets = generated_payload_res.dump(reveal_secrets=True)
        yaml_str = yaml.dump(generated_payload_res_with_secrets, default_flow_style=False, sort_keys=False)
        # upload the config payload contents to S3 or local file, without a temporary file
        logger.info(f"Writing the payload to file :\n {dpr_input.s3_payload_file}")
        await prefect_utils.upload_payload_bytes(yaml_str.encode("utf-8"), dpr_input.s3_payload_file)

        # Run the DPR processor
        processed_items = run_processor.submit(
            flow_env.serialize(),
            dpr_input.processor_name,
            generated_payload_res,
            cluster_info,
            dpr_input.s3_payload_file,
            dpr_input.input_products,
            wait_for=[payload_task],
        )
        try:
            processed_items.result()
        finally:
            logger.info("Deleting payload file")
            prefect_utils.delete_payload_file(dpr_input.s3_payload_file)

        processed = processed_items.result()

        # add derived_from links
        for processed_item in processed:
            output_id = processed_item.output_product_id

            if output_id not in lineage:
                raise ValueError(f"No payload lineage found for processed output '{output_id}'")

            added_hrefs: set[str] = set()
            for logical_source in sorted(lineage[output_id]):
                resolved_sources = source_items.get(logical_source, [])
                if not resolved_sources:
                    logger.warning("Skip lineage source '%s' because no STAC item was resolved", logical_source)
                    continue

                for source_item in resolved_sources:
                    source_href = source_item if isinstance(source_item, str) else source_item.get_self_href()

                    if not source_href:
                        logger.warning("Skip lineage source '%s' because it has no STAC self link", logical_source)
                        continue
                    source_href = lineage_href(source_href)
                    processed_item.stac_item.add_derived_from(source_href)
                    added_hrefs.add(source_href)

        # Publish processed items to the catalog
        published = catalog_flow.publish.submit(
            flow_env.serialize(),
            select_generated_products(
                dpr_input.generated_product_to_collection_identifier,
                dpr_input.instrument_mode,
            ),
            processed_items,
        )

        # Wait for last task to end.
        # NOTE: use .result() and not .wait() to unwrap and propagate exceptions, if any.
        published_items = published.result()  # type: ignore[unused-coroutine]
        return cast(list[dict[str, Any]], published_items)


def lineage_href(href: str) -> str:
    """
    Return the href of a 'derived_from' link to a source item.

    The href of an item of the RS-Server catalog is made relative, so that the catalog resolves it with its public
    URL, whatever the URL the flow used to reach it. The href of an item of another STAC API (e.g. the Copernicus
    DEM of EarthDataHub) is kept as is: made relative, it would point to a missing item of the RS-Server catalog.

    Args:
        href: Self href of the source item.

    Returns:
        The href of the 'derived_from' link.
    """
    parsed_href = urlsplit(href)
    if not parsed_href.path.startswith(CATALOG_PATH_PREFIX):
        return href
    return urlunsplit(("", "", parsed_href.path, parsed_href.query, parsed_href.fragment))


def add_adf_payload_sources(
    source_items: dict[str, list[Item | str]],
    adfs: set[tuple[str, str, str]],
    adf_path_items: dict[tuple[str, str], list[Item]],
) -> None:
    """
    Add the lineage sources of the ADFs that share a name, by their identifier in the payload.

    These ADFs have their own identifier in the payload, e.g. ETAD_1 and ETAD_2 for the ETAD of each input SLC (see
    adf_payload_ids), and the lineage of the outputs gives these identifiers, not the ADF name.

    Args:
        source_items: Lineage sources by ADF name or payload identifier, updated.
        adfs: ADFs of the payload: name, type and path.
        adf_path_items: Items of each ADF path, by ADF name and path.
    """
    for name, entries in adf_payload_ids(list(adfs)).items():
        for payload_id, _, path in entries:
            if payload_id != name and (items := adf_path_items.get((name, path))):
                source_items[payload_id] = list(items)


def build_and_generate_payload(
    logger,
    flow_env: FlowEnv,
    task_table: dict[str, Any],
    dpr_input: DprProcessIn,
    retry_config: RetryConfig,
) -> tuple[PrefectFuture[PayloadSchema], dict[str, list[Item | str]]]:  # (payload, source_items)
    """Build and generate the payload file and the lineage source items"""

    # Validate tasktable contents against json schema
    with open(TASK_TABLE_SCHEMA, encoding="utf-8") as opened:
        schema = json.load(opened)
    jsonschema.validate(instance=task_table, schema=schema)

    # Dictionary of external variables values from flow's input
    external_variables = {
        "start_datetime": dpr_input.start_datetime,
        "end_datetime": dpr_input.end_datetime,
        "reference_date": dpr_input.reference_date,
        "instrument_mode": dpr_input.instrument_mode,
        "satellite": dpr_input.satellite,
    }

    # Replace configured external variables from the task table with the input parameters
    task_table = replace_external_variables(task_table, external_variables)

    processing_mode = list(dpr_input.processing_mode) if dpr_input.processing_mode else None
    unit_list = build_unit_list(
        tasktable=task_table,
        pipeline=dpr_input.pipeline,
        unit=dpr_input.unit,
        processing_mode=processing_mode,
    )

    adfs_tasks_to_submit: list[tuple[dict[str, Any], tuple[str | None, Item | None]]] = []
    seen_adf_requests: set[str] = set()
    for unit in unit_list:
        if not unit.get("active", True):
            continue
        # For each input_adfs element computed on STEP 1
        for input_adfs in unit["input_adfs"]:
            # HACK for S1-ARD: REFERENCE_DB is not staged, see below
            if input_adfs["name"] == "REFERENCE_DB":
                continue
            # For each specific input in case of multiplicity=one_per_input
            specific_input_name, product_stac_items = resolve_specific_input_product_stac_items(
                input_adfs,
                task_table,
                unit,
                dpr_input.input_products,
                flow_env.rs_client,
            )
            for specific_input_product_stac_item in product_stac_items:
                request_key = json.dumps(
                    [
                        input_adfs,
                        specific_input_name,
                        specific_input_product_stac_item.to_dict() if specific_input_product_stac_item else None,
                    ],
                    sort_keys=True,
                )
                if request_key in seen_adf_requests:
                    logger.info("Reusing ADFS task for '%s' across processing units", input_adfs["name"])
                    continue
                specific_input_product = (specific_input_name, specific_input_product_stac_item)
                for alternative in input_adfs.get("alternatives", []):
                    render_aux_cql2(alternative, task_table, specific_input_product, input_adfs["name"])
                seen_adf_requests.add(request_key)
                adfs_tasks_to_submit.append((input_adfs, specific_input_product))

    tasks = []
    for input_adfs, specific_input_product in adfs_tasks_to_submit:
        if specific_input_product[1]:
            logger.info(
                f"Submitting {input_adfs['name']} ADFS task for input {specific_input_product[1]}",
            )
        tasks.append(
            process_input_adfs.submit(
                input_adfs,
                dpr_input,
                task_table,
                specific_input_product,
                retry_config.staging_retries,
                retry_config.staging_retry_delay,
            ),
        )

    try:
        aux_items: list[tuple[str, str, tuple[bool, ItemCollection]]] = [
            result
            for t in tasks
            if (result := cast(tuple[str, str, tuple[bool, ItemCollection]] | None, t.result())) is not None
        ]
    except (RuntimeError, KeyError) as err:
        raise err

    # A lineage source is either a staged ADF item or an input STAC self link.
    source_items: dict[str, list[Item | str]] = {}

    # Set of ADFS. Each tuple includes the adfs name, type and the s3/https storage path
    adfs: set[tuple[str, str, str]] = set()
    # Items of each ADF path, by ADF name and path
    adf_path_items: dict[tuple[str, str], list[Item]] = {}
    for name, adf_type, (status, item_collection) in aux_items:
        for item in item_collection.items:
            source_items.setdefault(name, []).append(item)

            if status:
                asset = next(iter(item.assets.values()))
                logger.info(f"ADFS '{name}' of type '{adf_type}': {asset.href}")
                path = zarr_store_root(asset.href)
                if adf_type == "folder":
                    path = adf_product_root(path, item.id)
                adfs.add((name, adf_type, path))
                adf_path_items.setdefault((name, path), []).append(item)
            else:
                raise ValueError(f"The adf input files {next(iter(item.assets.values()))} was not correctly staged")

    # HACK for S1-ARD: the REFERENCE_DB folder given by the S1 ARD flows, see S1ARD_REFERENCE_DB_PATH
    if ref_db_path := S1ARD_REFERENCE_DB_PATH.get():
        logger.info(f"S1-ARD REFERENCE_DB: {ref_db_path}")
        # The type is not 'folder' on purpose, so that the path is not truncated by build_adfs
        adfs.add(("REFERENCE_DB", "ADF_REFDB", ref_db_path))
        # The products of the processing are derived from the REFERENCE_DB that it reads
        if ref_db_item := S1ARD_REFERENCE_DB_ITEM.get():
            source_items["REFERENCE_DB"] = [ref_db_item]

    add_adf_payload_sources(source_items, adfs, adf_path_items)

    # generate the dpr payload file
    return (
        generate_payload.submit(
            flow_env,
            unit_list,
            list(adfs),
            dpr_input,
            external_modules=task_table.get("external_modules"),
        ),
        source_items,
    )
