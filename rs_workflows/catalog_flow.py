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

"""Catalog flow implementation"""

import json
import os
import re
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import Any

from prefect import flow, runtime, task
from prefect.artifacts import acreate_markdown_artifact
from pystac import Item, ItemCollection, Link

from rs_client import __version__ as rs_client_version
from rs_client.stac.catalog_client import CatalogClient
from rs_common.geometry_fix import fix_geojson_geometry
from rs_workflows.flow_utils import (
    DprProcessedItemMetadata,
    FlowEnv,
    FlowEnvArgs,
    FlowGeneratedProduct,
)
from rs_workflows.utils.prefect import get_logger

#################
# Catalog flows #
#################


@flow(name="search-catalog")
async def catalog_search(
    env: FlowEnvArgs,
    catalog_cql2: dict,
    error_if_empty: bool = False,
    collections: list[str] | None = None,
) -> ItemCollection | None:
    """
    Search Catalog items.

    Args:
        env: Prefect flow environment (at least the owner_id is required)
        catalog_cql2: CQL2 filter.
        error_if_empty: Raise a ValueError if the results are empty.
        collections: list of collection names to search in
    """
    logger = get_logger()

    # Init flow environment and opentelemetry span
    flow_env = FlowEnv(env)
    with flow_env.start_span(__name__, "catalog-search"):

        logger.info(f"Start Catalog search: {catalog_cql2}")
        catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
        found = catalog_client.search(
            method="POST",
            stac_filter=catalog_cql2.get("filter"),
            max_items=catalog_cql2.get("limit"),
            sortby=catalog_cql2.get("sortby"),
            collections=collections,
        )
        if (not found) and error_if_empty:
            raise ValueError(
                f"No Catalog item found for CQL2 filter: {json.dumps(catalog_cql2, indent=2)}",
            )
        logger.info(f"Catalog search found {len(found)} results: {found}")  # type: ignore
        return found


#################
# Catalog tasks #
#################


class CatalogPublishError(RuntimeError):
    """Some items could not be published to the catalog. The other items are published."""

    def __init__(self, message: str, published_items: list[dict[str, Any]] | None = None):
        super().__init__(message)
        self.published_items: list[dict[str, Any]] = published_items or []

    def __reduce__(self):
        """Keep the published items when the exception is serialized by Prefect."""
        return (type(self), (str(self), self.published_items))


# Prefixes of the fields of the STAC extensions that the DPR processors may declare without using them.
# The schema of these extensions requires at least one of their fields.
DPR_EXTENSION_FIELD_PREFIXES = {
    "classification": "classification:",
    "eo": "eo:",
    "processing": "processing:",
    "projection": "proj:",
    "sat": "sat:",
    "scientific": "sci:",
    "view": "view:",
}
CLASSIFICATION_NAME_INVALID_CHARACTERS = re.compile(r"[^0-9A-Za-z_-]")
ARTIFACT_KEY_INVALID_CHARACTERS = re.compile(r"[^a-z0-9-]")


def _has_field_with_prefix(value: Any, prefix: str) -> bool:
    """Return whether a key of the JSON value, at any depth, starts with the prefix."""
    if isinstance(value, dict):
        return any(
            (isinstance(key, str) and key.startswith(prefix)) or _has_field_with_prefix(val, prefix)
            for key, val in value.items()
        )
    if isinstance(value, list):
        return any(_has_field_with_prefix(val, prefix) for val in value)
    return False


def _fix_classification_classes(item: Item, logger) -> None:
    """
    Make the `classification:classes` of the item compliant to the classification extension: the DPR processors
    give classes without the required integer `value` (e.g. S3 OLCI L1: their pixel statistics), or with names that
    do not match the required pattern.
    """
    classes = item.properties.get("classification:classes")
    if not isinstance(classes, list):
        return
    used_values = {cls["value"] for cls in classes if isinstance(cls, dict) and _is_integer(cls.get("value"))}
    next_value = 0
    added_values: dict[Any, int] = {}
    for cls in classes:
        if not isinstance(cls, dict):
            continue
        name = cls.get("name")
        if isinstance(name, str) and CLASSIFICATION_NAME_INVALID_CHARACTERS.search(name):
            cls["name"] = CLASSIFICATION_NAME_INVALID_CHARACTERS.sub("_", name)
            logger.warning(f"Classification class name {name!r} is not valid. Renamed to {cls['name']!r}.")
        if not _is_integer(cls.get("value")):
            while next_value in used_values:
                next_value += 1
            cls["value"] = next_value
            used_values.add(next_value)
            added_values[cls.get("name")] = next_value
    if added_values:
        logger.warning(f"Classification classes without integer value. Values set: {added_values}")


def _is_integer(value: Any) -> bool:
    """Return whether the value is a JSON integer."""
    return isinstance(value, int) and not isinstance(value, bool)


def _fix_projection_shape(item: Item, logger) -> None:
    """
    Make the `proj:shape` of the item compliant to the projection extension: [rows, columns]. The DPR processors give
    a list of named grids instead (e.g. S3 OLCI L1: `[{"name": "FR", "rows": 2724, "columns": 4865}]`).
    """
    shape = item.properties.get("proj:shape")
    if shape is None or (isinstance(shape, list) and all(_is_integer(size) for size in shape)):
        return
    if (
        isinstance(shape, list)
        and len(shape) == 1
        and isinstance(shape[0], dict)
        and _is_integer(shape[0].get("rows"))
        and _is_integer(shape[0].get("columns"))
    ):
        item.properties["proj:shape"] = [shape[0]["rows"], shape[0]["columns"]]
        logger.warning(f"proj:shape {shape} is not valid. Set to {item.properties['proj:shape']}.")
    else:
        del item.properties["proj:shape"]
        logger.warning(f"proj:shape {shape} is not valid. Removed.")


def _is_positive_integer(value: Any) -> bool:
    """Return whether the value is a JSON integer greater than or equal to 1."""
    return _is_integer(value) and value >= 1


def _is_datetime(value: Any) -> bool:
    """Return whether the value is an RFC 3339 date-time string."""
    if not isinstance(value, str):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


# Validity of the satellite extension fields, from https://stac-extensions.github.io/sat/v1.1.0/schema.json
SATELLITE_FIELD_CHECKS: dict[str, Callable[[Any], bool]] = {
    "sat:absolute_orbit": _is_positive_integer,
    "sat:relative_orbit": _is_positive_integer,
    "sat:orbit_cycle": _is_positive_integer,
    "sat:orbit_state": lambda value: value in ("ascending", "descending", "geostationary"),
    "sat:anx_datetime": _is_datetime,
    "sat:platform_international_designator": lambda value: isinstance(value, str) and bool(value),
}


def _fix_satellite_fields(item: Item, logger) -> None:
    """
    Remove the satellite extension fields with an invalid value. The DPR processors give placeholder values when the
    orbit is unknown (e.g. S3 HKTM raw: `sat:absolute_orbit: -1`, `sat:orbit_cycle: null`, `sat:orbit_state: ""`).
    """
    for field, is_valid in SATELLITE_FIELD_CHECKS.items():
        if field in item.properties and not is_valid(item.properties[field]):
            value = item.properties.pop(field)
            logger.warning(f"{field} {value!r} is not valid. Removed.")


# STAC Processing fields, facility, and schema used when publishing generated products.
PROCESSING_STRING_FIELDS = ("processing:lineage", "processing:level", "processing:facility", "processing:version")
RS_PROCESSING_FACILITY = "Reference System"
PROCESSING_SCHEMA = "https://stac-extensions.github.io/processing/v1.2.0/schema.json"
PROCESSING_SCHEMA_PATTERN = re.compile(
    r"https://stac-extensions\.github\.io/processing/v(\d+)\.(\d+)\.\d+/schema\.json",
)


def _fix_processing_fields(fields: dict[str, Any], location: str, logger) -> None:
    """
    Make the fields of the processing extension compliant to its schema:
    https://stac-extensions.github.io/processing/v1.2.0/schema.json

    The DPR processors give `processing:expression: "systematic"` (e.g. S3 OLCI L1, from the mappings of eopf-safe),
    a string instead of an object with a format and an expression: this value is the lineage of the product, so it is
    moved to `processing:lineage` if this field is not given, else removed.

    Args:
        fields: Properties of the item, or fields of one of its assets, fixed in place
        location: Where the fields are, for the logs
        logger: Logger
    """
    if "processing:expression" in fields:
        expression = fields["processing:expression"]
        if not (
            isinstance(expression, dict) and isinstance(expression.get("format"), str) and "expression" in expression
        ):
            del fields["processing:expression"]
            if isinstance(expression, str) and expression and "processing:lineage" not in fields:
                fields["processing:lineage"] = expression
                logger.warning(
                    f"processing:expression {expression!r} of the {location} is not valid. "
                    "Moved to processing:lineage.",
                )
            else:
                logger.warning(f"processing:expression {expression!r} of the {location} is not valid. Removed.")
    for field in PROCESSING_STRING_FIELDS:
        if field in fields and not isinstance(fields[field], str):
            value = fields.pop(field)
            logger.warning(f"{field} {value!r} of the {location} is not valid. Removed.")
    if "processing:software" in fields:
        software = fields["processing:software"]
        if not isinstance(software, dict) or not all(
            isinstance(name, str) and name and isinstance(version, str) for name, version in software.items()
        ):
            del fields["processing:software"]
            logger.warning(f"processing:software {software!r} of the {location} is not valid. Removed.")
    if "processing:datetime" in fields:
        _fix_processing_datetime(fields, location, logger)


def _fix_processing_datetime(fields: dict[str, Any], location: str, logger) -> None:
    """Set the `processing:datetime` in UTC with the `Z` suffix required by the processing extension, or remove it."""
    value = fields["processing:datetime"]
    if isinstance(value, str) and (value.endswith("Z") or value.endswith("+00:00")) and _is_datetime(value):
        return
    if not _is_datetime(value):
        del fields["processing:datetime"]
        logger.warning(f"processing:datetime {value!r} of the {location} is not valid. Removed.")
        return
    processing_datetime = datetime.fromisoformat(value.replace("Z", "+00:00"))
    # A datetime without time zone is in UTC, as all the datetimes of the DPR products
    if processing_datetime.tzinfo is not None:
        processing_datetime = processing_datetime.astimezone(timezone.utc)
    fields["processing:datetime"] = processing_datetime.replace(tzinfo=None).isoformat() + "Z"
    logger.warning(
        f"processing:datetime {value!r} of the {location} is not in UTC. Set to {fields['processing:datetime']!r}.",
    )


def _remove_unused_extensions(item: Item, logger) -> None:
    """Remove the STAC extensions declared by the DPR processors without any of their fields."""
    item_dict = item.to_dict(include_self_link=False, transform_hrefs=False)
    for extension in list(item.stac_extensions):
        match = re.match(r"https://stac-extensions\.github\.io/([^/]+)/", extension)
        prefix = DPR_EXTENSION_FIELD_PREFIXES.get(match.group(1)) if match else None
        if prefix and not _has_field_with_prefix(item_dict, prefix):
            item.stac_extensions.remove(extension)
            logger.warning(f"STAC extension {extension} is declared but none of its fields is used. Removed.")


def fix_dpr_item(item: Item, logger) -> None:
    """
    Fix the content of a STAC item generated by a DPR processor so that the catalog accepts it.

    TEMPFIX: these fixes should be done by the DPR processors.
    """
    # Items generated by DPR may contain empty geometry list
    if not item.geometry:
        item.geometry = None
    fix_geojson_geometry(item)
    # Items generated by DPR may contain empty bbox list
    if not item.bbox:
        item.bbox = None
    instruments = item.properties.get("instruments")
    if instruments is not None and not isinstance(instruments, list):
        item.properties["instruments"] = [instruments]
    # Items generated by DPR may contain other
    # values than  ['producer', 'licensor', 'processor', 'host'] for ['properties']['providers']['roles']
    valid_roles = {"producer", "licensor", "processor", "host"}
    providers = item.properties.get("providers", [])
    valid_providers = []
    for provider in providers:
        name = provider.get("name")
        if not isinstance(name, str) or not name:
            logger.warning("Provider name must be a nonempty string. Removing provider.")
            continue
        roles = provider.get("roles")
        # ensure roles is a list before checking
        if isinstance(roles, list):
            # find first invalid role; returns None if all are valid
            invalid_role = next((r for r in roles if r not in valid_roles), None)
            if invalid_role:
                logger.warning(
                    f"Provider role '{invalid_role}' is not valid. Valid roles: {valid_roles}. Removing provider.",
                )
                continue
        valid_providers.append(provider)
    if item.properties.get("providers"):
        item.properties["providers"] = valid_providers
    _fix_classification_classes(item, logger)
    _fix_projection_shape(item, logger)
    _fix_satellite_fields(item, logger)
    _fix_processing_fields(item.properties, "item", logger)
    for key, asset in item.assets.items():
        _fix_processing_fields(asset.extra_fields, f"asset {key}", logger)
    _remove_unused_extensions(item, logger)


async def _create_item_artifact(item: Item, target_collection: str) -> None:
    """Add the STAC item, as sent to the catalog, as an artifact of the flow run."""
    key = ARTIFACT_KEY_INVALID_CHARACTERS.sub("-", f"stac-item-{item.id}".lower())
    await acreate_markdown_artifact(
        key=key,
        markdown=f"# STAC item {item.id}\n\n```json\n{json.dumps(item.to_dict(), indent=2)}\n```",
        description=f"STAC item {item.id} published to the catalog collection {target_collection}",
    )


@task(name="Publish to catalog")
async def publish(
    env: FlowEnvArgs,
    generated_product_to_collection_identifier: list[FlowGeneratedProduct],
    items_metadata: list[DprProcessedItemMetadata],
) -> list[dict[str, Any]]:
    """
    Publish items to the catalog.

    Each item is added as an artifact of the flow run. When an item cannot be prepared or the catalog rejects it, the
    error is logged and the next items are published anyway (cf request from story 1125), then the task fails.

    Args:
        env: Prefect flow environment
        generated_product_to_collection_identifier: Catalog collections of the generated products
        items_metadata: List of DprProcessedItemMetadata containing items to publish

    Returns:
        The published STAC items serialized as JSON-compatible dictionaries.

    Raises:
        CatalogPublishError: If some items are not published. Its `published_items` are the published items.
    """
    logger = get_logger()
    flow_env = FlowEnv(env)

    catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
    published_items: list[dict[str, Any]] = []
    failed_item_ids: list[str] = []

    with flow_env.start_span(__name__, "publish-to-catalog"):
        for item_metadata in items_metadata:
            item = item_metadata.stac_item
            try:
                published_items.append(
                    await _publish_item(catalog_client, item_metadata, generated_product_to_collection_identifier),
                )
            except Exception as e:  # pylint: disable=broad-exception-caught
                # continue to the next item (cf request from story 1125), the task fails at the end
                logger.error(
                    f"Exception `{e}` while preparing/publishing item `{item.id}`: "
                    f"{json.dumps(item.to_dict(), indent=2)}",
                    exc_info=True,
                )
                failed_item_ids.append(item.id)

    logger.info("End catalog publishing")
    if failed_item_ids:
        raise CatalogPublishError(
            f"Failed to publish {len(failed_item_ids)} item(s) to the catalog: {failed_item_ids}. "
            f"Published item(s): {[item['id'] for item in published_items]}",
            published_items,
        )
    return published_items


async def _publish_item(
    catalog_client: CatalogClient,
    item_metadata: DprProcessedItemMetadata,
    generated_product_to_collection_identifier: list[FlowGeneratedProduct],
) -> dict[str, Any]:
    """Fix an item, add it as an artifact of the flow run and publish it to the catalog.

    Returns:
        The published STAC item serialized as a JSON-compatible dictionary.
    """
    logger = get_logger()
    item = item_metadata.stac_item
    # Resolve destination collection using metadata from STAC item
    target_collection = resolve_collection(item_metadata, generated_product_to_collection_identifier)
    fix_dpr_item(item, logger)

    # Use the Reference System facility for all generated products (RSPY-1207).
    item.properties["processing:facility"] = RS_PROCESSING_FACILITY
    item.properties.setdefault("processing:software", {})["rs-python"] = rs_client_version

    # PRIP requires Processing 1.2.0 or later (STAC-PRIP-CORE-REQ-0102).
    processing_schema = PROCESSING_SCHEMA
    for extension in item.stac_extensions:
        match = PROCESSING_SCHEMA_PATTERN.fullmatch(extension)
        if match and tuple(map(int, match.groups())) >= (1, 2):
            processing_schema = extension
            break
    # Keep one Processing declaration and preserve all other STAC extensions.
    item.stac_extensions = [
        extension for extension in item.stac_extensions if not PROCESSING_SCHEMA_PATTERN.fullmatch(extension)
    ] + [processing_schema]

    # Add processing url link for each STAC item
    platform = os.environ.get("RSPY_PREFECT_URL")
    item.add_link(
        Link(
            rel="processing-execution",
            media_type="application/json",
            target=f"{platform}/runs/flow-run/{runtime.flow_run.id}",
        ),
    )
    await _create_item_artifact(item, target_collection)

    logger.info("Publishing product %s to %s. This may take a while...", item.id, target_collection)
    # TODO: adjust timeout as needed. Current value is 6 hours.
    logger.info("Using timeout of 21600 seconds for catalog item publishing")
    response = catalog_client.add_item(target_collection, item, timeout=21600)
    logger.info(
        "Publishing product %s to %s done. Response %s with message: \n%s",
        item.id,
        target_collection,
        response.status_code,
        response.text,
    )
    published_item = item.to_dict()
    published_item["collection"] = target_collection
    return published_item


@task(name="search-catalog")
async def catalog_search_task(*args, **kwargs) -> ItemCollection | None:
    """See: search"""
    return await catalog_search.fn(*args, **kwargs)


@task(name="Get catalog item")
async def get_item(
    env: FlowEnvArgs,
    target_collection,
    item,
):
    """
    Get a catalog item by its ID.
    """
    flow_env = FlowEnv(env)
    catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
    return catalog_client.get_item(target_collection, item)


def resolve_collection(
    item_metadata: DprProcessedItemMetadata,
    generated_product_to_collection_identifier: list[FlowGeneratedProduct],
) -> str:
    """Resolve the target collection for a given product metadata.

    The matching logic uses both output_product_id and product_type from the
    DprProcessedItemMetadata to find the corresponding FlowGeneratedProduct.
    Wildcards ('*') are supported for product_type in FlowGeneratedProduct.

    Returns:
        The resolved target collection name.

    Raises:
        ValueError: If the product cannot be resolved to any collection.
    """
    logger = get_logger()
    logger.info(
        f"Resolving target collection for item metadata: {item_metadata}"
        f" with generated_product_to_collection_identifier: {generated_product_to_collection_identifier}",
    )

    # We prioritize matches in the following order:
    # 1. Exact Name, Exact Type
    # 2. Exact Name, Wildcard Type (least specific)
    # wildcards for name are NOT supported, they don't make sense in this context as tasktable don't support them

    target_collection = None
    for gen_prod in generated_product_to_collection_identifier:
        if gen_prod.name != item_metadata.output_product_id:
            continue
        # 1. Exact Name, Exact Type
        if item_metadata.product_type == gen_prod.product_type:
            target_collection = gen_prod.target_collection
            logger.info(f"Exact match (Name & Type) found: {gen_prod}, resolved collection: {target_collection}")
            break
        # 2. Exact Name, Wildcard Type
        if gen_prod.product_type == "*" and target_collection is None:
            # Raises if the collection name is not specified, this protection is also set in
            # build_output_products from payload_generator.py.
            target_collection = gen_prod.target_collection
            logger.info(
                f"Match with Exact Name & Wildcard Type: {gen_prod}, resolved collection: {target_collection}",
            )

    if not target_collection:
        raise ValueError(
            f"No match for {item_metadata.output_product_id} in "
            f"{generated_product_to_collection_identifier}. "
            f"Could not find a collection to publish the stac_item from: {item_metadata}",
        )

    return target_collection


def get_generated_product_collections(
    generated_product_to_collection_identifier: list[FlowGeneratedProduct],
) -> list[str]:
    """
    Return the catalog collections of the generated products, in the order of the mapping, without duplicates.

    Raises:
        ValueError: If the collection of a generated product cannot be determined.
    """
    return list(dict.fromkeys(p.target_collection for p in generated_product_to_collection_identifier))


async def check_collections_exist(flow_env: FlowEnv, collections: Iterable[str]) -> None:
    """
    Check that the catalog collections exist. The flows don't create the missing collections: the catalog
    collections are created by the RS operators/administrators only.

    The flows call it as soon as possible, before staging or processing anything, so that a configuration error
    (missing collection or wrong collection name) is reported at the very beginning of the processing.

    Args:
        flow_env: Prefect flow environment.
        collections: Catalog collections to check.

    Raises:
        ValueError: If at least one collection is missing from the catalog.
    """
    logger = get_logger()
    collections = list(dict.fromkeys(collections))
    logger.info(f"Checking that the catalog collections exist: {collections}")

    catalog_client: CatalogClient = flow_env.rs_client.get_catalog_client()
    missing: list[str] = []
    for collection in collections:
        try:
            catalog_client.get_collection(collection)
        except RuntimeError:
            missing.append(collection)

    if missing:
        message = (
            f"❌ The following catalog collections are missing for owner {catalog_client.owner_id!r}: {missing}. "
            "The flows don't create the collections: ask an RS operator/administrator to create them, "
            "or fix the collection names in the Prefect variable or in the flow parameters."
        )
        logger.error(message)
        raise ValueError(message)
    logger.info(f"✅ The catalog collections exist: {collections}")
