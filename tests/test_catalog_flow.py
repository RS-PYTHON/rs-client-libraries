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

"""Unit tests for catalog_flow.py"""

from datetime import datetime, timezone
from importlib.metadata import version
from unittest.mock import AsyncMock, MagicMock

import pytest
import responses
from pystac import Asset, Item
from starlette import status

from rs_client.stac import catalog_client
from rs_workflows import catalog_flow
from rs_workflows.flow_utils import (
    DprProcessedItemMetadata,
    FlowEnvArgs,
    FlowGeneratedProduct,
)
from tests.conftest import MOCKED_RSPY_WEBSITE, OWNER_ID


@pytest.mark.asyncio
@pytest.mark.parametrize("include_valid_providers", [True, False])
async def test_publish_tempfixes(
    mocker,
    monkeypatch,
    mocked_rspy_landing_pages,
    include_valid_providers,
):  # pylint: disable=unused-argument
    """Test the temporary fixes in the publish function."""
    env = FlowEnvArgs(owner_id=OWNER_ID)

    # Mock FlowEnv to avoid Prefect block loading
    mock_logger = MagicMock()
    mocker.patch(
        "rs_workflows.catalog_flow.get_logger",
        return_value=mock_logger,
    )
    mocker.patch(
        "rs_common.geometry_fix.get_run_logger",
        return_value=mock_logger,
    )
    real_catalog_client = catalog_client.CatalogClient(
        MOCKED_RSPY_WEBSITE,
        "test-api-key",
        OWNER_ID,
    )
    flow_env_mock = MagicMock()
    flow_env_mock.rs_client.get_catalog_client.return_value = real_catalog_client
    flow_env_mock.start_span.return_value.__enter__ = lambda self: MagicMock()
    flow_env_mock.start_span.return_value.__exit__ = lambda self, *args: None
    monkeypatch.setattr(
        catalog_flow,
        "FlowEnv",
        lambda env: flow_env_mock,
    )
    artifact_mock = AsyncMock()
    monkeypatch.setattr(catalog_flow, "acreate_markdown_artifact", artifact_mock)

    # Keep the publishing test independent of the remote STAC schemas.
    mocker.patch.object(Item, "validate")
    spy_add_item = mocker.spy(catalog_client.CatalogClient, "add_item")

    # Mock Catalog API calls
    collection_id = "OUTPUT_GRD_COLLECTION"
    responses.post(
        f"{MOCKED_RSPY_WEBSITE}/catalog/collections/{OWNER_ID}:{collection_id}/items",
        json={"status": status.HTTP_200_OK},
        status=status.HTTP_200_OK,
    )

    catalog_mapping = [
        FlowGeneratedProduct(name="item1", product_type="S1_GRD", collection_name=collection_id),
    ]

    # empty geometry and bbox should be set to None
    items_metadata_1 = [
        DprProcessedItemMetadata(
            stac_item=Item(
                id="item1",
                properties={
                    "product:type": "S1_GRD",
                    "datetime": "2024-01-01T00:00:00Z",
                },
                datetime=datetime(2024, 1, 1, tzinfo=timezone.utc),
                geometry=[],  # type: ignore[arg-type]
                bbox=[],  # type: ignore[arg-type]
            ),
            product_type="S1_GRD",
            output_product_id="item1",
        ),
    ]

    published_items = await catalog_flow.publish.fn(env, catalog_mapping, items_metadata_1)
    artifact_mock.assert_awaited_once()
    assert artifact_mock.call_args.kwargs["key"] == "stac-item-item1"
    assert '"id": "item1"' in artifact_mock.call_args.kwargs["markdown"]

    # verify geometry and bbox were set to None
    _, added_collection, added_item = spy_add_item.call_args_list[0][0]
    assert added_collection == collection_id
    assert added_item.geometry is None
    assert added_item.bbox is None
    assert added_item.properties["processing:facility"] == "Reference System"
    assert added_item.properties["processing:software"] == {"rs-python": version("rs-client-libraries")}
    assert added_item.stac_extensions == ["https://stac-extensions.github.io/processing/v1.2.0/schema.json"]
    assert published_items == [{**added_item.to_dict(), "collection": collection_id}]

    # instruments as string should be converted to list
    spy_add_item.reset_mock()
    items_metadata_2 = [
        DprProcessedItemMetadata(
            stac_item=Item(
                id="item1",
                properties={
                    "product:type": "S1_GRD",
                    "datetime": "2024-01-01T00:00:00Z",
                    "instruments": "instrument1",  # String instead of list
                    "processing:facility": "Processor facility",
                    "processing:software": {"EOPF_CPM": "3.0.0", "DPR": "1.0.0", "rs-python": "old"},
                },
                stac_extensions=[
                    "https://stac-extensions.github.io/processing/v1.1.0/schema.json",
                    "https://stac-extensions.github.io/processing/v1.3.0/schema.json",
                    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
                ],
                datetime=datetime(2024, 1, 1, tzinfo=timezone.utc),
                geometry={"type": "Point", "coordinates": [0, 0]},
                bbox=[0, 0, 0, 0],
            ),
            product_type="S1_GRD",
            output_product_id="item1",
        ),
    ]

    published_items = await catalog_flow.publish.fn(env, catalog_mapping, items_metadata_2)
    _, _, added_item = spy_add_item.call_args_list[0][0]
    assert added_item.properties["instruments"] == ["instrument1"]
    assert added_item.properties["processing:facility"] == "Reference System"
    assert added_item.properties["processing:software"] == {
        "EOPF_CPM": "3.0.0",
        "DPR": "1.0.0",
        "rs-python": version("rs-client-libraries"),
    }
    assert added_item.stac_extensions == [
        "https://stac-extensions.github.io/file/v2.1.0/schema.json",
        "https://stac-extensions.github.io/processing/v1.3.0/schema.json",
    ]
    assert published_items == [{**added_item.to_dict(), "collection": collection_id}]

    # invalid provider roles should be filtered
    spy_add_item.reset_mock()
    items_metadata_3 = [
        DprProcessedItemMetadata(
            stac_item=Item(
                id="item1",
                properties={
                    "product:type": "S1_GRD",
                    "datetime": "2024-01-01T00:00:00Z",
                    "providers": (
                        [
                            {"name": "valid", "roles": ["producer", "host"]},
                            {"name": "invalid_role", "roles": ["invalid"]},
                            {"name": "mixed", "roles": ["processor", "bad"]},
                            {"name": "no_roles", "other": "info"},
                        ]
                        if include_valid_providers
                        else []
                    )
                    + [
                        {"name": [], "roles": ["processor"]},
                        {"name": [], "roles": ["producer"]},
                        {"name": "", "roles": ["producer"]},
                        {"name": None},
                        {"name": 123},
                        {"roles": ["host"]},
                    ],
                },
                datetime=datetime(2024, 1, 1, tzinfo=timezone.utc),
                geometry={"type": "Point", "coordinates": [0, 0]},
                bbox=[0, 0, 0, 0],
            ),
            product_type="S1_GRD",
            output_product_id="item1",
        ),
    ]

    published_items = await catalog_flow.publish.fn(env, catalog_mapping, items_metadata_3)
    _, _, added_item = spy_add_item.call_args_list[0][0]
    providers = added_item.properties["providers"]
    assert providers == (
        [{"name": "valid", "roles": ["producer", "host"]}, {"name": "no_roles", "other": "info"}]
        if include_valid_providers
        else []
    )
    assert published_items == [{**added_item.to_dict(), "collection": collection_id}]


@pytest.mark.asyncio
async def test_publish_fails_after_publishing_next_items(
    mocker,
    monkeypatch,
    mocked_rspy_landing_pages,
):  # pylint: disable=unused-argument
    """When some items of a batch fail, all the other items are published, each error is logged, then the task
    fails with the published items."""
    env = FlowEnvArgs(owner_id=OWNER_ID)

    mock_logger = MagicMock()
    mocker.patch("rs_workflows.catalog_flow.get_logger", return_value=mock_logger)
    mocker.patch("rs_common.geometry_fix.get_run_logger", return_value=mock_logger)

    flow_env_mock = MagicMock()
    flow_env_mock.rs_client.get_catalog_client.return_value = catalog_client.CatalogClient(
        MOCKED_RSPY_WEBSITE,
        "test-api-key",
        OWNER_ID,
    )
    flow_env_mock.start_span.return_value.__enter__ = lambda self: MagicMock()
    flow_env_mock.start_span.return_value.__exit__ = lambda self, *args: None
    monkeypatch.setattr(catalog_flow, "FlowEnv", lambda env: flow_env_mock)
    artifact_mock = AsyncMock()
    monkeypatch.setattr(catalog_flow, "acreate_markdown_artifact", artifact_mock)

    ids = [f"item{index}" for index in range(1, 11)]
    # item3 cannot be prepared (no collection for its product type), the catalog rejects item5
    catalog_mapping = [
        FlowGeneratedProduct(name=item_id, product_type="S1_GRD", collection_name="OUTPUT_GRD_COLLECTION")
        for item_id in ids
        if item_id != "item3"
    ]
    items_metadata = [
        DprProcessedItemMetadata(
            stac_item=Item(
                id=item_id,
                properties={"product:type": "S1_GRD"},
                datetime=datetime(2024, 1, 1, tzinfo=timezone.utc),
                geometry={"type": "Point", "coordinates": [0, 0]},
                bbox=[0, 0, 0, 0],
            ),
            product_type="S1_GRD",
            output_product_id=item_id,
        )
        for item_id in ids
    ]

    def add_item_side_effect(collection_id, item, timeout=21600):  # pylint: disable=unused-argument
        if item.id == "item5":
            raise RuntimeError("catalog publish failed")
        response = MagicMock()
        response.status_code = status.HTTP_200_OK
        response.text = "ok"
        return response

    add_item_mock = mocker.patch.object(catalog_client.CatalogClient, "add_item", side_effect=add_item_side_effect)

    with pytest.raises(
        catalog_flow.CatalogPublishError,
        match=r"Failed to publish 2 item\(s\) to the catalog: \['item3', 'item5'\]",
    ) as error:
        await catalog_flow.publish.fn(env, catalog_mapping, items_metadata)

    published_ids = [item_id for item_id in ids if item_id not in ("item3", "item5")]
    assert [call.args[1].id for call in add_item_mock.call_args_list] == [
        item_id for item_id in ids if item_id != "item3"
    ]
    assert [item["id"] for item in error.value.published_items] == published_ids
    mock_logger.warning.assert_not_called()
    error_messages = [call.args[0] for call in mock_logger.error.call_args_list]
    assert len(error_messages) == 2
    assert "Could not find a collection" in error_messages[0] and "item3" in error_messages[0]
    assert "catalog publish failed" in error_messages[1] and "item5" in error_messages[1]
    # The items sent to the catalog are added as artifacts, the rejected one included
    assert [call.kwargs["key"] for call in artifact_mock.call_args_list] == [
        f"stac-item-{item_id}" for item_id in ids if item_id != "item3"
    ]


@pytest.mark.asyncio
async def test_check_collections_exist(
    mocker,
    mocked_rspy_landing_pages,
):  # pylint: disable=unused-argument
    """The existing collections are accepted, the missing ones are reported and never created."""
    mocker.patch("rs_workflows.catalog_flow.get_logger", return_value=MagicMock())
    real_catalog_client = catalog_client.CatalogClient(MOCKED_RSPY_WEBSITE, "test-api-key", OWNER_ID)
    flow_env_mock = MagicMock()
    flow_env_mock.rs_client.get_catalog_client.return_value = real_catalog_client
    spy_add_collection = mocker.spy(catalog_client.CatalogClient, "add_collection")

    def collection_url(name: str) -> str:
        return f"{MOCKED_RSPY_WEBSITE}/catalog/collections/{OWNER_ID}:{name}"

    for name in ("s03sral0c", "s03olcl0_"):
        responses.get(
            collection_url(name),
            json={
                "type": "Collection",
                "stac_version": "1.0.0",
                "id": f"{OWNER_ID}_{name}",
                "description": name,
                "license": "proprietary",
                "extent": {
                    "spatial": {"bbox": [[-180, -90, 180, 90]]},
                    "temporal": {"interval": [[None, None]]},
                },
                "links": [],
            },
            status=status.HTTP_200_OK,
        )
    for name in ("S03SRAL0C", "s03missing"):
        responses.get(
            collection_url(name),
            json={"code": "NotFound", "description": f"Collection {name} not found."},
            status=status.HTTP_404_NOT_FOUND,
        )

    # Case 1: all the collections exist
    await catalog_flow.check_collections_exist(flow_env_mock, ["s03sral0c", "s03olcl0_", "s03sral0c"])

    # Case 2: the missing collections are all reported, and not created
    with pytest.raises(ValueError, match=r"missing.*\['S03SRAL0C', 's03missing'\].*RS operator/administrator"):
        await catalog_flow.check_collections_exist(flow_env_mock, ["S03SRAL0C", "s03olcl0_", "s03missing"])
    spy_add_collection.assert_not_called()


def test_get_generated_product_collections():
    """The collections default to the product type in lowercase, without duplicates."""
    mapping = [
        FlowGeneratedProduct(name="S03SRAL0C", product_type="S03SRAL0C"),
        FlowGeneratedProduct(name="S03OLCL0", product_type="S03OLCL0_"),
        FlowGeneratedProduct(name="S03CACHE", product_type="*", collection_name="s3_production_cache_s3l0"),
        FlowGeneratedProduct(name="S03OLCL0_BIS", product_type="S03OLCL0_"),
    ]
    assert catalog_flow.get_generated_product_collections(mapping) == [
        "s03sral0c",
        "s03olcl0_",
        "s3_production_cache_s3l0",
    ]

    with pytest.raises(ValueError, match="cannot be '\\*' if the collection name is not specified"):
        catalog_flow.get_generated_product_collections([FlowGeneratedProduct(name="ANY", product_type="*")])


def test_fix_dpr_item_s3_olci_l1():
    """The S3 OLCI L1 item, as generated by the processor, is fixed so that the catalog accepts it."""
    item = Item(
        id="S03OLCEFR_20261209T154638_00119_A0125_TD73",
        geometry={"type": "Point", "coordinates": [0, 0]},
        bbox=[0, 0, 0, 0],
        datetime=datetime(2026, 12, 9, tzinfo=timezone.utc),
        properties={
            "proj:shape": [{"name": "FR", "rows": 2724, "columns": 4865}],
            "classification:classes": [
                {"name": "invalid", "count": 203007, "percentage": 1.531867},
                {"name": "duplicated", "percentage": 24.157585, "count": 3201426},
                {"name": "saline_water", "percentage": 100.0},
            ],
        },
        stac_extensions=[
            "https://stac-extensions.github.io/classification/v2.0.0/schema.json",
            "https://stac-extensions.github.io/view/v1.1.0/schema.json",
            "https://stac-extensions.github.io/scientific/v1.0.0/schema.json",
            "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
        ],
    )

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert item.properties["proj:shape"] == [2724, 4865]
    assert item.properties["classification:classes"] == [
        {"name": "invalid", "count": 203007, "percentage": 1.531867, "value": 0},
        {"name": "duplicated", "percentage": 24.157585, "count": 3201426, "value": 1},
        {"name": "saline_water", "percentage": 100.0, "value": 2},
    ]
    # The view and scientific extensions are declared without any of their fields
    assert item.stac_extensions == [
        "https://stac-extensions.github.io/classification/v2.0.0/schema.json",
        "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
    ]


def test_fix_dpr_item_s3_olci_l2():
    """The S3 OLCI L2 item declares the electro-optical extension without any of its fields: it is removed."""
    item = Item(
        id="S03OLCLFR_20261209T154637_00119_A0125_T131",
        geometry={"type": "Point", "coordinates": [0, 0]},
        bbox=[0, 0, 0, 0],
        datetime=datetime(2026, 12, 9, tzinfo=timezone.utc),
        properties={"eopf:origin_datetime": "2026-12-09T16:51:54.728000+00:00", "sat:orbit_state": "descending"},
        stac_extensions=[
            "https://cs-si.github.io/eopf-stac-extension/v1.2.0/schema.json",
            "https://stac-extensions.github.io/eo/v2.0.0/schema.json",
            "https://stac-extensions.github.io/sat/v1.1.0/schema.json",
        ],
    )
    item.add_asset("data", Asset(href="s3://bucket/item.zarr", roles=["data", "metadata"]))

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert item.stac_extensions == [
        "https://cs-si.github.io/eopf-stac-extension/v1.2.0/schema.json",
        "https://stac-extensions.github.io/sat/v1.1.0/schema.json",
    ]

    # The extension is kept when one of its fields is used
    item.stac_extensions.append("https://stac-extensions.github.io/eo/v2.0.0/schema.json")
    item.properties["eo:cloud_cover"] = 71.7
    catalog_flow.fix_dpr_item(item, MagicMock())
    assert "https://stac-extensions.github.io/eo/v2.0.0/schema.json" in item.stac_extensions


def test_fix_dpr_item_keeps_valid_content():
    """The classification values, valid projection shapes and used extensions are kept; the invalid class names are
    fixed and the grids that cannot be represented by a single shape are removed."""
    extensions = [
        "https://stac-extensions.github.io/classification/v2.0.0/schema.json",
        "https://stac-extensions.github.io/projection/v2.0.0/schema.json",
        "https://stac-extensions.github.io/view/v1.1.0/schema.json",
    ]
    item = Item(
        id="item",
        geometry={"type": "Point", "coordinates": [0, 0]},
        bbox=[0, 0, 0, 0],
        datetime=datetime(2026, 12, 9, tzinfo=timezone.utc),
        properties={
            "proj:shape": [{"name": "FR", "rows": 2, "columns": 3}, {"name": "RR", "rows": 1, "columns": 1}],
            "classification:classes": [
                {"name": "no value"},
                {"name": "zero", "value": 0},
                {"name": "two", "value": 2},
                {"name": "bool", "value": True},
            ],
        },
        stac_extensions=list(extensions),
    )
    item.add_asset("data", Asset(href="s3://bucket/item.zarr", extra_fields={"proj:code": "EPSG:4326"}))
    item.assets["data"].extra_fields["view:sun_elevation"] = 10.0

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert "proj:shape" not in item.properties
    assert item.properties["classification:classes"] == [
        {"name": "no_value", "value": 1},
        {"name": "zero", "value": 0},
        {"name": "two", "value": 2},
        {"name": "bool", "value": 3},
    ]
    # The projection and view fields of the asset keep their extensions
    assert item.stac_extensions == extensions

    shape = [2, 3]
    item.properties["proj:shape"] = shape
    catalog_flow.fix_dpr_item(item, MagicMock())
    assert item.properties["proj:shape"] == shape


def test_fix_dpr_item_s3_hktm_raw():
    """The satellite fields given with placeholder values by the S3 HKTM raw processor are removed."""
    sat_extension = "https://stac-extensions.github.io/sat/v1.1.0/schema.json"
    item = Item(
        id="S03HKMRAW_20261210T134749_00000_A-001_TDF7",
        geometry=None,
        bbox=None,
        datetime=datetime(2026, 12, 10, tzinfo=timezone.utc),
        properties={
            "sat:absolute_orbit": -1,
            "sat:anx_datetime": -1,
            "sat:orbit_cycle": None,
            "sat:orbit_state": "",
            "sat:platform_international_designator": "2016-011A",
            "sat:relative_orbit": -1,
        },
        stac_extensions=[sat_extension],
    )

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert {key: value for key, value in item.properties.items() if key.startswith("sat:")} == {
        "sat:platform_international_designator": "2016-011A",
    }
    assert item.stac_extensions == [sat_extension]

    # Without any satellite field left, the extension is removed
    del item.properties["sat:platform_international_designator"]
    catalog_flow.fix_dpr_item(item, MagicMock())
    assert not item.stac_extensions


def test_fix_dpr_item_keeps_valid_satellite_fields():
    """The valid satellite fields are kept."""
    properties = {
        "sat:absolute_orbit": 56321,
        "sat:relative_orbit": 138,
        "sat:orbit_cycle": 147,
        "sat:orbit_state": "ascending",
        "sat:anx_datetime": "2026-12-10T12:17:16.123456Z",
        "sat:platform_international_designator": "2016-011A",
    }
    item = Item(
        id="item",
        geometry=None,
        bbox=None,
        datetime=datetime(2026, 12, 10, tzinfo=timezone.utc),
        properties=dict(properties),
        stac_extensions=["https://stac-extensions.github.io/sat/v1.1.0/schema.json"],
    )

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert {key: value for key, value in item.properties.items() if key.startswith("sat:")} == properties


def test_fix_dpr_item_processing_expression():
    """The S3 OLCI L1 processing expression, a string, is moved to the processing lineage."""
    processing_extension = "https://stac-extensions.github.io/processing/v1.2.0/schema.json"
    item = Item(
        id="S03OLCERR_20250612T020913_00119_A0046_T674",
        geometry=None,
        bbox=None,
        datetime=datetime(2025, 6, 12, tzinfo=timezone.utc),
        properties={
            "processing:expression": "systematic",
            "processing:level": "L1",
            "processing:software": {"EOPF_CPM": "3.0.0", "S3OLCI": "1.0.0"},
            "processing:datetime": "2026-12-14T10:11:12.123456",
        },
        stac_extensions=[processing_extension],
    )
    item.add_asset("data", Asset(href="s3://bucket/item.zarr", extra_fields={"processing:expression": "systematic"}))

    catalog_flow.fix_dpr_item(item, MagicMock())

    assert {key: value for key, value in item.properties.items() if key.startswith("processing:")} == {
        "processing:lineage": "systematic",
        "processing:level": "L1",
        "processing:software": {"EOPF_CPM": "3.0.0", "S3OLCI": "1.0.0"},
        "processing:datetime": "2026-12-14T10:11:12.123456Z",
    }
    assert item.assets["data"].extra_fields == {"processing:lineage": "systematic"}
    assert item.stac_extensions == [processing_extension]


def test_fix_dpr_item_invalid_processing_fields():
    """The invalid processing fields are removed, the valid ones are kept, the extension is removed if none is left."""
    processing_extension = "https://stac-extensions.github.io/processing/v1.2.0/schema.json"
    expression = {"format": "gdal-calc", "expression": "A*B"}
    item = Item(
        id="item",
        geometry=None,
        bbox=None,
        datetime=datetime(2026, 12, 14, tzinfo=timezone.utc),
        properties={
            "processing:expression": "nominal",
            "processing:lineage": "systematic",
            "processing:facility": None,
            "processing:version": 3,
            "processing:software": {"EOPF_CPM": None},
            "processing:datetime": "2026-12-14T11:11:12+01:00",
        },
        stac_extensions=[processing_extension],
    )
    item.add_asset("data", Asset(href="s3://bucket/item.zarr", extra_fields={"processing:expression": expression}))

    catalog_flow.fix_dpr_item(item, MagicMock())

    # The lineage is kept, so the expression is removed; the datetime is set in UTC
    assert {key: value for key, value in item.properties.items() if key.startswith("processing:")} == {
        "processing:lineage": "systematic",
        "processing:datetime": "2026-12-14T10:11:12Z",
    }
    assert item.assets["data"].extra_fields == {"processing:expression": expression}
    assert item.stac_extensions == [processing_extension]

    # Without any processing field left, the extension is removed
    item.properties["processing:datetime"] = "not a datetime"
    del item.properties["processing:lineage"]
    del item.assets["data"].extra_fields["processing:expression"]
    catalog_flow.fix_dpr_item(item, MagicMock())
    assert "processing:datetime" not in item.properties
    assert not item.stac_extensions
