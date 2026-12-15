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
"""test of helper functions for dpr_flow.py"""

import datetime
import json
import typing

import pytest
import zarr
from pystac import Item

from rs_client.ogcapi import dpr_client
from rs_client.ogcapi.dpr_client import ClusterInfo, DprProcessor
from rs_workflows import dpr_flow
from rs_workflows.dpr_flow import (
    build_sub_product_assets,
    clean_paths,
    compute_eopf_origin_datetime,
    create_stac_item,
    find_zarr_stores,
    find_zarr_zip,
    get_stac_extensions,
    remove_credentials_from_zarr_metadata,
    remove_url_credentials,
    run_processor,
    s3_list,
    update_eopf_assets,
)
from rs_workflows.flow_utils import (
    DprProcessedItemMetadata,
    FlowEnvArgs,
    FlowInputProduct,
)
from rs_workflows.payload_generator import RSPY_CATALOG_BUCKET
from tests.conftest import MOCKED_BUCKET, OWNER_ID
from tests.test_utils import setup_worklow_test_env

CLUSTER_INFO = ClusterInfo("", "", "", "")

EDH_URL = "https://edh:edh_key_secret@api.earthdatahub.destine.eu/copernicus-dem/GLO-30-v1.zarr"
EDH_URL_WITHOUT_CREDENTIALS = "https://api.earthdatahub.destine.eu/copernicus-dem/GLO-30-v1.zarr"


@pytest.fixture(autouse=True)
def _no_metadata_cleaning(mocker):
    """Most tests list Zarr files that don't exist: don't read them to remove the credentials of their URLs."""
    mocker.patch("rs_workflows.dpr_flow.remove_credentials_from_zarr_metadata", return_value=[])


def mock_zarr_groups(mocker, *group_uris: str):
    """Mock the zarr library detection of Zarr groups: only the given URIs are Zarr groups."""
    return mocker.patch("rs_workflows.dpr_flow.is_zarr_group", side_effect=lambda uri: uri in group_uris)


def test_s3_list_rejects_local_paths(mocker):
    """A local path must not be parsed as an S3 path, whose first folder would be taken as a bucket."""
    get_s3_bucket = mocker.patch("rs_workflows.dpr_flow.prefect_utils.get_s3_bucket")
    with pytest.raises(ValueError, match="Not an S3 path"):
        s3_list("/mnt/share/ads-01/run-id/cslcs.zarr")
    get_s3_bucket.assert_not_called()


def test_s3_list_returns_full_s3_paths(mocker):
    """
    Verify that s3_list returns fully-qualified S3 paths for all objects
    found under a given prefix and that the S3 filter is called with the
    correctly normalized prefix.
    """
    s3_prefix = "s3://my-bucket/some/prefix"

    mock_s3_bucket = mocker.Mock()
    mock_s3_bucket.bucket_name = "my-bucket"

    mock_bucket_resource = mocker.Mock()
    mock_objects = mocker.Mock()

    mock_bucket_resource.objects = mock_objects
    mock_s3_bucket._get_bucket_resource.return_value = mock_bucket_resource  # pylint: disable=protected-access

    mock_obj_1 = mocker.Mock()
    mock_obj_1.key = "some/prefix/file1.txt"

    mock_obj_2 = mocker.Mock()
    mock_obj_2.key = "some/prefix/file2.txt"

    mock_objects.filter.return_value = [mock_obj_1, mock_obj_2]

    mocker.patch(
        "rs_workflows.dpr_flow.prefect_utils.get_s3_bucket",
        return_value=(mock_s3_bucket, "some/prefix"),
    )

    result = s3_list(s3_prefix)

    assert result == [
        "s3://my-bucket/some/prefix/file1.txt",
        "s3://my-bucket/some/prefix/file2.txt",
    ]

    mock_objects.filter.assert_called_once_with(Prefix="some/prefix/")


def test_find_zarr_stores(mocker):
    """
    Verify that find_zarr_stores correctly finds the product names and Zarr
    store URIs from a list of files.

    The function should:
    - Include the Zarr groups that are directly under the base path: base_path/product_name
    - Exclude the Zarr groups that are deeper in the directory structure
    - Exclude the directories that are not Zarr groups
    """
    base_path = "s3://my-bucket/output"
    mock_zarr_groups(
        mocker,
        "s3://my-bucket/output/product_a",
        "s3://my-bucket/output/product_b",
        "s3://my-bucket/output/S03OLCL0_",
        "s3://my-bucket/output/product_c/subdir",
        "s3://my-bucket/output/product_d/deep/nested",
    )

    files = [
        # Valid Zarr stores (should be included)
        "s3://my-bucket/output/product_a/.zattrs",
        "s3://my-bucket/output/product_b/.zattrs",
        "s3://my-bucket/output/S03OLCL0_/.zattrs",
        # Too deep - nested subdirectories (should be excluded)
        "s3://my-bucket/output/product_c/subdir/.zattrs",
        "s3://my-bucket/output/product_d/deep/nested/.zattrs",
        # Not Zarr stores (should be excluded)
        "s3://my-bucket/output/product_e/data.json",
        "s3://my-bucket/output/product_f/metadata.xml",
        # Other files in product directories (should be excluded)
        "s3://my-bucket/output/product_a/data.zarr",
        "s3://my-bucket/output/product_b/config.yaml",
    ]

    result = find_zarr_stores(files, base_path)

    # Should only include the three valid Zarr stores
    assert len(result) == 3
    assert ("product_a", "s3://my-bucket/output/product_a") in result
    assert ("product_b", "s3://my-bucket/output/product_b") in result
    assert ("S03OLCL0_", "s3://my-bucket/output/S03OLCL0_") in result


def test_find_zarr_stores_prefers_root_store(mocker):
    """
    Verify that an output path which is itself a Zarr group is treated as
    the product store and nested groups are ignored.
    """
    base_path = "s3://my-bucket/output/product-root"
    mock_zarr_groups(
        mocker,
        base_path,
        f"{base_path}/conditions",
        f"{base_path}/measurements",
        f"{base_path}/quality",
    )

    files = [
        "s3://my-bucket/output/product-root/.zattrs",
        "s3://my-bucket/output/product-root/conditions/.zattrs",
        "s3://my-bucket/output/product-root/measurements/.zattrs",
        "s3://my-bucket/output/product-root/quality/.zattrs",
    ]

    result = find_zarr_stores(files, base_path)

    assert result == [("product-root", "s3://my-bucket/output/product-root")]


def test_find_zarr_stores_with_trailing_slash(mocker):
    """
    Verify that find_zarr_stores works correctly when base_path
    has a trailing slash.
    """
    base_path = "s3://my-bucket/output/"  # Note the trailing slash
    mock_zarr_groups(mocker, "s3://my-bucket/output/product_a", "s3://my-bucket/output/product_b")

    files = [
        "s3://my-bucket/output/product_a/.zattrs",
        "s3://my-bucket/output/product_b/.zattrs",
    ]

    result = find_zarr_stores(files, base_path)

    assert len(result) == 2
    assert ("product_a", "s3://my-bucket/output/product_a") in result
    assert ("product_b", "s3://my-bucket/output/product_b") in result


def test_find_zarr_stores_with_products_container(mocker):
    """
    Verify that find_zarr_stores supports outputs grouped under
    a products container without accepting arbitrary nested Zarr groups.
    """
    base_path = "s3://my-bucket/output"
    mock_zarr_groups(
        mocker,
        "s3://my-bucket/output/products/product_a",
        "s3://my-bucket/output/products/product_b",
        "s3://my-bucket/output/products/product_c/group",
        "s3://my-bucket/output/product_d/subdir",
    )

    files = [
        "s3://my-bucket/output/products/product_a/.zattrs",
        "s3://my-bucket/output/products/product_b/.zattrs",
        "s3://my-bucket/output/products/product_c/group/.zattrs",
        "s3://my-bucket/output/product_d/subdir/.zattrs",
    ]

    result = find_zarr_stores(files, base_path)

    assert result == [
        ("product_a", "s3://my-bucket/output/products/product_a"),
        ("product_b", "s3://my-bucket/output/products/product_b"),
    ]


def test_find_zarr_stores_ignores_similar_prefixes(mocker):
    """
    Verify that paths outside the base path are ignored even when their
    string prefix is similar to base_path.
    """
    base_path = "s3://my-bucket/output"
    mock_zarr_groups(mocker, "s3://my-bucket/output-extra/product_a", "s3://my-bucket/output/product_b")

    files = [
        "s3://my-bucket/output-extra/product_a/.zattrs",
        "s3://my-bucket/output/product_b/.zattrs",
    ]

    result = find_zarr_stores(files, base_path)

    assert result == [("product_b", "s3://my-bucket/output/product_b")]


def test_find_zarr_stores_empty_list(mocker):
    """
    Verify that find_zarr_stores returns an empty list when
    given an empty file list.
    """
    mock_zarr_groups(mocker)
    result = find_zarr_stores([], "s3://my-bucket/output")
    assert not result


def test_find_zarr_stores_no_matches(mocker):
    """
    Verify that find_zarr_stores returns an empty list when
    no Zarr group matches the expected layout.
    """
    base_path = "s3://my-bucket/output"
    mock_zarr_groups(mocker, "s3://my-bucket/output/product_b/subdir")
    files = [
        "s3://my-bucket/output/product_a/data.json",
        "s3://my-bucket/output/product_b/subdir/.zattrs",
    ]

    result = find_zarr_stores(files, base_path)
    assert not result


def test_create_stac_items_builds_items_with_assets_and_eopf_metadata(mocker):
    """
    Verify that create_stac_item constructs STAC Items correctly from
    EOPF feature dictionaries, injects mandatory properties, and attaches
    assets corresponding to output products.

    This test mocks Item and Asset constructors and ensures:
    - Each feature results in one Item being created
    - STAC properties like stac_version are correctly set
    - Assets are built with correct href, title, media_type, and extra_fields
    - Assets are attached to the corresponding Item
    """

    eopf_feature = {
        "id": "feature_1",
        "geometry": {"type": "Point", "coordinates": [0, 0]},
        "bbox": [0, 0, 0, 0],
        "properties": {
            "datetime": "2024-01-01T00:00:00",
        },
    }

    mock_item_cls = mocker.patch("rs_workflows.dpr_flow.Item")
    mock_asset_cls = mocker.patch("rs_workflows.dpr_flow.Asset")

    mock_item = mocker.Mock()
    mock_item.id = "feature_1"
    mock_item.assets = {}

    mock_item_cls.return_value = mock_item

    create_stac_item(
        eopf_origin_datetime="2024-01-10T12:00:00",
        eopf_feature=eopf_feature,
        s3_data_location="s3://my-bucket/output/feature_1.zarr",
        product_name="feature_1.zarr",
        dpr_processor=DprProcessor.S1L0,
    )

    first_call_kwargs = mock_item_cls.call_args_list[0].kwargs
    assert first_call_kwargs["id"] == "feature_1.zarr"
    assert isinstance(first_call_kwargs["datetime"], datetime.datetime)
    assert first_call_kwargs["properties"]["eopf:origin_datetime"] == "2024-01-10T12:00:00"
    assert first_call_kwargs["properties"]["stac_version"] == "1.1.0"
    assert "feature_1.zarr" in first_call_kwargs["assets"]

    # Asset built correctly
    mock_asset_cls.assert_called_with(
        href="s3://my-bucket/output/feature_1.zarr",
        title="feature_1.zarr",
        media_type="application/vnd+zarr",
        roles=["data", "metadata"],
        # the following is commented out in the actual code
        # search for RSPY-280 in the dpr_flow.py file
        # extra_fields=mocker.ANY,
    )


def test_create_stac_item_adds_zarr_zip_asset():
    """An additional application/zip asset is added when a zarr.zip href is given."""
    feature = {"geometry": None, "bbox": None, "properties": {"datetime": "2024-01-01T00:00:00"}}
    item = create_stac_item(
        eopf_origin_datetime=None,
        eopf_feature=feature,
        s3_data_location="s3://b/out/P.zarr",
        product_name="P.zarr",
        dpr_processor=DprProcessor.S1L0,
        zarr_zip_href="s3://b/out/P.zarr.zip",
    )
    assert item.assets["P.zarr"].href == "s3://b/out/P.zarr"
    zip_asset = item.assets["P.zarr.zip"]
    assert zip_asset.href == "s3://b/out/P.zarr.zip"
    assert zip_asset.media_type == "application/zip"
    assert zip_asset.roles == ["data"]


@pytest.mark.parametrize("trailing_slash", ["/", ""])
@pytest.mark.parametrize("existing_keys, expected", [(["out/P.zarr.zip"], "s3://b/out/P.zarr.zip"), ([], None)])
def test_find_zarr_zip(mocker, existing_keys, expected, trailing_slash):
    """The zip is detected only if present next to the zarr (v2 or v3) product."""
    bucket = mocker.Mock()
    objs = [mocker.Mock(key=k) for k in existing_keys]
    bucket._get_bucket_resource.return_value.objects.filter.return_value = objs  # pylint: disable=protected-access
    get_bucket = mocker.patch(
        "rs_workflows.dpr_flow.prefect_utils.get_s3_bucket",
        return_value=(bucket, "out/P.zarr.zip"),
    )

    assert find_zarr_zip(f"s3://b/out/P.zarr{trailing_slash}") == expected
    get_bucket.assert_called_once_with("s3://b/out/P.zarr.zip")


def test_find_zarr_zip_ignores_non_zarr_product(mocker):
    """No lookup is done when the product is not a .zarr."""
    get_bucket = mocker.patch("rs_workflows.dpr_flow.prefect_utils.get_s3_bucket")
    assert find_zarr_zip("s3://b/out/P.safe") is None
    get_bucket.assert_not_called()


def test_create_stac_item_uses_created_when_datetime_is_null():
    """Use the created timestamp as the STAC datetime when the source is null."""
    eopf_feature = {
        "id": "feature_1",
        "geometry": None,
        "bbox": None,
        "properties": {
            "datetime": None,
            "created": "2024-01-01T00:00:00",
        },
    }

    item = create_stac_item(
        eopf_origin_datetime=None,
        eopf_feature=eopf_feature,
        s3_data_location="s3://my-bucket/output/feature_1.zarr",
        product_name="feature_1",
        dpr_processor=DprProcessor.S1L0,
    )

    assert item.datetime == datetime.datetime(2024, 1, 1)
    assert item.properties["datetime"] == "2024-01-01T00:00:00"


@typing.no_type_check
def test_update_eopf_assets_happy_path(mocker, mocked_processor_output):
    """
    Verify that the update_eopf_assets Prefect task correctly orchestrates
    discovery and processing of EOPF products:

    - Lists all files under the output S3 path
    - Extracts product names and associated .zattrs metadata
    - Reads and parses the .zattrs metadata
    - Extracts EOPF product types
    - Builds STAC items from the extracted metadata
    - Returns the STAC items and the list of product types
    """
    env = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())

    s3_path, expected_items = mocked_processor_output

    payload = mocker.Mock()
    payload.io.output_products = [
        mocker.Mock(id="dummy_prod_id", path=f"s3://{RSPY_CATALOG_BUCKET}/{s3_path}/"),
    ]

    # Call method
    items_metadata = update_eopf_assets.fn(
        env=env,
        input_products=[
            FlowInputProduct(name="input_name", item_id="dummy_id", collection_name="dummy_collection"),
        ],
        payload=payload,
        dpr_processor=DprProcessor.S1L0,
    )

    # Check results
    assert [asset.product_type for asset in items_metadata] == [
        expected_item["properties"]["product:type"] for expected_item in expected_items.values()
    ]
    assert {asset.stac_item.id: asset.stac_item.to_dict() for asset in items_metadata} == expected_items
    for asset in items_metadata:
        assert asset.output_product_id == "dummy_prod_id"


def test_update_eopf_assets_raises_on_missing_io_config(mocker):
    """Raise a clear error if the payload has no I/O configuration."""
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    payload = mocker.Mock()
    payload.io = None

    with pytest.raises(RuntimeError, match="Payload io configuration is missing"):
        update_eopf_assets.fn(mocker.Mock(), [], payload, DprProcessor.S1L0)


def test_update_eopf_assets_raises_on_missing_zattrs(mocker):
    """
    Verify that update_eopf_assets raises RuntimeError when the Zarr product
    metadata cannot be read (e.g., the Zarr group does not exist).
    """
    env = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())

    # Mock find_zarr_stores to return one product
    mocker.patch(
        "rs_workflows.dpr_flow.find_zarr_stores",
        return_value=[("prod1", "s3://bucket/prod1")],
    )
    # Mock s3_list to avoid actual S3 calls
    mocker.patch("rs_workflows.dpr_flow.s3_list", return_value=[])

    mocker.patch(
        "rs_workflows.dpr_flow.compute_eopf_origin_datetime",
        return_value="2024-01-10T12:00:00",
    )

    mocker.patch("rs_workflows.dpr_flow.get_input_product_items", return_value=[])

    # Mock read_zarr_attributes to fail, triggering the error
    mocker.patch("rs_workflows.dpr_flow.read_zarr_attributes", side_effect=FileNotFoundError("not found"))

    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(path="s3://bucket/path")]
    test_input_products = [FlowInputProduct(name="input", item_id="id", collection_name="coll")]

    with pytest.raises(RuntimeError, match="Could not read Zarr metadata from s3://bucket/prod1. Exiting."):
        update_eopf_assets.fn(
            env=env,
            input_products=test_input_products,
            payload=payload,
            dpr_processor=DprProcessor.S1L0,
        )


@pytest.mark.parametrize(
    "zattrs_data",
    [
        pytest.param({"other_metadata": {}}, id="missing-stac-discovery"),
        pytest.param({"stac_discovery": {}}, id="missing-properties"),
    ],
)
def test_update_eopf_assets_raises_on_missing_discovery_properties(mocker, zattrs_data):
    """Reject output metadata without the required EOPF discovery properties."""
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch("rs_workflows.dpr_flow.s3_list", return_value=["s3://bucket/output/prod/.zattrs"])
    mock_zarr_groups(mocker, "s3://bucket/output/prod")
    mocker.patch("rs_workflows.dpr_flow.read_zarr_attributes", return_value=zattrs_data)
    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(id="output", path="s3://bucket/output")]

    with pytest.raises(
        RuntimeError,
        match="does not contain EOPF discovery metadata",
    ):
        update_eopf_assets.fn(mocker.Mock(), [], payload, DprProcessor.S1L0)


def test_update_eopf_assets_skips_non_final_products(mocker):
    """
    Verify that update_eopf_assets processes only final products.
    Note: Filtering of non-final products happens in run_processor before
    calling update_eopf_assets, so this function only receives final products.
    """
    env = mocker.Mock()
    mocker.patch(
        "rs_workflows.dpr_flow.compute_eopf_origin_datetime",
        return_value="2024-01-10T12:00:00",
    )
    mocker.patch("rs_workflows.dpr_flow.get_input_product_items", return_value=[])
    input_products = [FlowInputProduct(name="input", item_id="input_1", collection_name="inputs")]

    # Mock only final products (non-final products are already filtered by run_processor)
    mock_prod_final = mocker.Mock(path="s3://out/final", final_product=True)

    payload = mocker.Mock()
    payload.io.output_products = [mock_prod_final]  # Only final products

    # Mock s3_list and extract to return something for the final product
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mock_s3_list = mocker.patch("rs_workflows.dpr_flow.s3_list", return_value=["s3://out/final/prod/.zattrs"])

    mocker.patch(
        "rs_workflows.dpr_flow.find_zarr_stores",
        return_value=[("prod", "s3://out/final/prod")],
    )

    mocker.patch(
        "rs_workflows.dpr_flow.read_zarr_attributes",
        return_value={
            "stac_discovery": {
                "id": "item1",
                "properties": {"product:type": "S1_L0"},
            },
        },
    )
    mocker.patch("rs_workflows.dpr_flow.create_stac_item", return_value=[mocker.Mock()])

    # Run function
    update_eopf_assets.fn(
        env=env,
        input_products=input_products,
        payload=payload,
        dpr_processor=DprProcessor.S1L0,
    )

    # Assert s3_list was called for the final product path
    mock_s3_list.assert_called_once_with("s3://out/final")


@pytest.mark.parametrize("mocked_dpr_response", ["s3_l0"], indirect=True, ids=[""])
@pytest.mark.asyncio
async def test_run_processor_filters_non_final_products(
    mocker,
    mocked_dpr_response,  # /dpr/processes/s3_l0/execution, /dpr/jobs/{job_id}
    mocked_processor_log,
):  # pylint: disable=unused-argument
    """
    Verify that run_processor correctly filters out non-final products from
    payload.io.output_products before processing.

    This test ensures that:
    - Products with final_product=False are removed from the payload
    - Products with final_product=True are kept
    - The DPR processor is called with the filtered payload
    - update_eopf_assets receives the filtered payload
    """
    await setup_worklow_test_env()

    # # Mock environment and dependencies
    # env = mocker.Mock()
    processor = "s3_l0"
    s3_payload_run = f"s3://{MOCKED_BUCKET}/payload.yaml"
    input_products = [FlowInputProduct(name="input", item_id="input1", collection_name="inputs")]

    # Create mock products: 2 final, 1 non-final
    mock_prod_final_1 = mocker.Mock(id="product_final_1", path="s3://out/final1", final_product=True)
    mock_prod_final_2 = mocker.Mock(id="product_final_2", path="s3://out/final2", final_product=True)
    mock_prod_intermediate = mocker.Mock(id="product_intermediate", path="s3://out/intermediate", final_product=False)

    # Create payload with mixed products
    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io = mocker.Mock()
    payload.io.output_products = [mock_prod_final_1, mock_prod_intermediate, mock_prod_final_2]

    # Mock Prefect logger
    mock_logger = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mock_logger)

    # Spy DPR client
    spy_run_process = mocker.spy(dpr_client.DprClient, "run_process")
    spy_wait_for_job = mocker.spy(dpr_client.DprClient, "wait_for_job")
    # mock_dpr_client = mocker.Mock()
    # mock_job_status = mocker.Mock()
    # mock_dpr_client.run_process.return_value = mock_job_status
    # mock_dpr_client.wait_for_job.return_value = None
    # mock_flow_env.rs_client.get_dpr_client.return_value = mock_dpr_client

    # mocker.patch("rs_workflows.dpr_flow.FlowEnv", return_value=mock_flow_env)

    # Mock record_performance_indicators
    mocker.patch("rs_workflows.dpr_flow.record_performance_indicators")

    # Mock update_eopf_assets to return mock STAC items
    items_metadata = [
        DprProcessedItemMetadata(
            stac_item=mocker.Mock(),
            product_type="S03OLCL0_",
            output_product_id="product_final_1",
        ),
        DprProcessedItemMetadata(
            stac_item=mocker.Mock(),
            product_type="S03SLSL0_",
            output_product_id="product_final_2",
        ),
    ]
    mocker.patch("rs_workflows.dpr_flow.update_eopf_assets", return_value=items_metadata)

    # Run the function
    result = await run_processor.fn(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        processor=processor,
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run=s3_payload_run,
        input_products=input_products,
    )

    # Verify that non-final products were filtered out
    assert len(payload.io.output_products) == 2
    assert mock_prod_final_1 in payload.io.output_products
    assert mock_prod_final_2 in payload.io.output_products
    assert mock_prod_intermediate not in payload.io.output_products

    # Verify logger was called for the filtered product
    mock_logger.info.assert_any_call(
        "Output product product_intermediate is not marked as final_product, skipping catalog registration.",
    )

    # Verify DPR client was called
    # mock_dpr_client.run_process.assert_called_once()
    # mock_dpr_client.wait_for_job.assert_called_once_with(mock_job_status, mock_logger, "'s3_l0' processor")
    spy_run_process.assert_called_once()
    spy_wait_for_job.assert_called_once()
    assert spy_wait_for_job.call_args.kwargs["process_id"] == processor

    # Verify result is the items metadata from update_eopf_assets
    assert result == items_metadata


@pytest.mark.asyncio
async def test_run_processor_raises_on_missing_io_config(mocker):
    """
    Verify that run_processor raises ValueError when payload.io is None.
    """
    env = mocker.Mock()
    processor = "s3_l0"
    cluster_info = mocker.Mock()
    s3_payload_run = "s3://bucket/payload.json"
    input_products = [FlowInputProduct(name="input", item_id="input1", collection_name="inputs")]

    # Create payload with None io
    payload = mocker.Mock()
    payload.io = None

    # Mock Prefect logger
    mocker.patch("rs_workflows.dpr_flow.get_logger")

    # Mock FlowEnv
    mock_flow_env = mocker.Mock()
    mock_span = mocker.Mock()
    mock_span.__enter__ = mocker.Mock(return_value=mock_span)
    mock_span.__exit__ = mocker.Mock(return_value=False)
    mock_flow_env.start_span.return_value = mock_span
    mocker.patch("rs_workflows.dpr_flow.FlowEnv", return_value=mock_flow_env)

    # Verify ValueError is raised
    with pytest.raises(ValueError, match="Payload io configuration is missing"):
        await run_processor.fn(
            env=env,
            processor=processor,
            payload=payload,
            cluster_info=cluster_info,
            s3_payload_run=s3_payload_run,
            input_products=input_products,
        )


def make_mock_item(origin_datetime: str, mocker):
    """Return a random product with eopf datetieme set"""
    mock_item = mocker.Mock()
    mock_item.to_dict.return_value = {
        "properties": {
            "eopf:origin_datetime": origin_datetime,
        },
    }
    return mock_item


def test_compute_eopf_origin_datetime_single_item(mocker):
    """
    Verify that compute_eopf_origin_datetime returns the correct maximum
    eopf:origin_datetime when a single CADU item is retrieved from the catalog.

    This test mocks:
    - catalog_flow.get_item.submit to return a mocked future
    - future.result() to return a mocked item with a predefined eopf:origin_datetime
    """
    env = mocker.Mock()
    env.serialize.return_value = {"env": "data"}

    input_products = [FlowInputProduct(name="input", item_id="CADU_1", collection_name="COLLECTION_1")]

    mock_item = make_mock_item("2024-01-10T12:00:00Z", mocker)

    mock_future = mocker.Mock()
    mock_future.result.return_value = mock_item

    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch(
        "rs_workflows.dpr_flow.catalog_flow.get_item.submit",
        return_value=mock_future,
    )

    result = compute_eopf_origin_datetime(env, input_products)

    assert result == "2024-01-10T12:00:00+00:00"


def test_compute_eopf_origin_datetime_multiple_items_returns_max(mocker):
    """
    Verify that compute_eopf_origin_datetime returns the maximum eopf:origin_datetime
    when multiple CADU items are retrieved from the catalog.

    This test mocks:
    - catalog_flow.get_item.submit to return multiple futures
    - Each future.result() returns a mocked item with a predefined eopf:origin_datetime
    - Ensures the function computes the latest datetime correctly
    """
    env = mocker.Mock()
    env.serialize.return_value = {"env": "data"}

    input_products = [
        FlowInputProduct(name="input1", item_id="CADU_1", collection_name="COLLECTION_1"),
        FlowInputProduct(name="input2", item_id="CADU_2", collection_name="COLLECTION_2"),
    ]
    item_1 = make_mock_item("2024-01-01T00:00:00Z", mocker)
    item_2 = make_mock_item("2024-02-01T00:00:00Z", mocker)

    future_1 = mocker.Mock()
    future_1.result.return_value = item_1

    future_2 = mocker.Mock()
    future_2.result.return_value = item_2

    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch(
        "rs_workflows.dpr_flow.catalog_flow.get_item.submit",
        side_effect=[future_1, future_2],
    )

    result = compute_eopf_origin_datetime(env, input_products)
    assert result == "2024-02-01T00:00:00+00:00"


def test_compute_eopf_origin_datetime_raises_on_missing_item(mocker):
    """
    Verify that compute_eopf_origin_datetime raises RuntimeError when an
    input item cannot be found in the catalog.
    """
    env = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())

    # Mock catalog_flow.get_item.submit to return a future whose result() is None
    mock_future = mocker.Mock()
    mock_future.result.return_value = None
    mocker.patch("rs_workflows.dpr_flow.catalog_flow.get_item.submit", return_value=mock_future)

    input_products = [FlowInputProduct(name="input", item_id="missing_id", collection_name="some_coll")]

    with pytest.raises(RuntimeError, match="No valid items found to compute eopf:origin_datetime") as excinfo:
        compute_eopf_origin_datetime(env, input_products)

    # Verify the original cause contains the specific message requested by the user
    assert "Expected valid input product item missing_id was not found" in str(excinfo.value.__cause__)


def test_compute_eopf_origin_datetime_raises_on_empty_input(mocker):
    """
    Verify that compute_eopf_origin_datetime raises RuntimeError when
    input_products is empty.
    """
    env = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())

    with pytest.raises(RuntimeError, match="No valid input products found to compute eopf:origin_datetime"):
        compute_eopf_origin_datetime(env, [])


def test_compute_eopf_origin_datetime_raises_on_catalog_error(mocker):
    """
    Verify that compute_eopf_origin_datetime raises RuntimeError
    when retrieving CADU items from the catalog fails.
    """
    env = mocker.Mock()
    env.serialize.return_value = {"env": "data"}

    input_products = [FlowInputProduct(name="input", item_id="CADU_FAIL", collection_name="COLLECTION_FAIL")]

    mocker.patch(
        "rs_workflows.dpr_flow.get_logger",
        return_value=mocker.Mock(),
    )

    mocker.patch(
        "rs_workflows.dpr_flow.catalog_flow.get_item.submit",
        side_effect=RuntimeError("Catalog unavailable"),
    )

    with pytest.raises(
        RuntimeError,
        match="No valid items found to compute eopf:origin_datetime",
    ):
        compute_eopf_origin_datetime(env, input_products)


def test_no_eopf_origin_datetime(mocker):
    """
    Verify that compute_eopf_origin_datetime throws a ValueError when
    none of the items has eopf:origin_datetime field.

    This test mocks:
    - catalog_flow.get_item.submit to return a mocked future
    - future.result() to return a mocked item with a predefined eopf:origin_datetime = ''
    """
    env = mocker.Mock()
    env.serialize.return_value = {"env": "data"}

    input_products = [FlowInputProduct(name="input", item_id="CADU_1", collection_name="COLLECTION_1")]

    mock_item = make_mock_item("", mocker)

    mock_future = mocker.Mock()
    mock_future.result.return_value = mock_item

    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch(
        "rs_workflows.dpr_flow.catalog_flow.get_item.submit",
        return_value=mock_future,
    )

    with pytest.raises(
        ValueError,
        match="Maximum eopf datetime could not be computed",
    ):
        compute_eopf_origin_datetime(env, input_products)


def test_clean_paths_removes_existing_directories(mocker, tmp_path):
    """
    Verify that clean_paths calls shutil.rmtree for each path that exists
    and is a directory, and logs an info message for each removal.
    """

    dir_a = tmp_path / "dir_a"
    dir_b = tmp_path / "dir_b"
    dir_a.mkdir()
    dir_b.mkdir()

    mock_logger = mocker.Mock()
    mock_rmtree = mocker.patch("rs_workflows.dpr_flow.shutil.rmtree")

    clean_paths([str(dir_a), str(dir_b)], mock_logger)

    assert mock_rmtree.call_count == 2
    mock_rmtree.assert_any_call(str(dir_a))
    mock_rmtree.assert_any_call(str(dir_b))
    # One info call per directory removed
    assert mock_logger.info.call_count >= 2


def test_clean_paths_removes_the_empty_run_folder(mocker, tmp_path):
    """The folder of the run is deleted when all its paths are deleted, kept if it contains other files."""
    run_folder = tmp_path / "job-id"
    (run_folder / "temporary" / "eoptmp-1234").mkdir(parents=True)
    (run_folder / "slcs").mkdir()
    other_run_folder = tmp_path / "other-job-id"
    (other_run_folder / "temporary").mkdir(parents=True)
    (other_run_folder / "DEM").mkdir()

    clean_paths(
        [str(run_folder / "temporary"), str(run_folder / "slcs"), str(other_run_folder / "temporary")],
        mocker.Mock(),
    )

    assert not run_folder.exists()
    assert sorted(path.name for path in tmp_path.iterdir()) == ["other-job-id"]
    assert [path.name for path in other_run_folder.iterdir()] == ["DEM"]


def test_clean_paths_warns_and_skips_nonexistent_path(mocker, tmp_path):
    """
    Verify that clean_paths emits a warning and skips paths that do not exist,
    without raising an exception.
    """

    nonexistent = str(tmp_path / "does_not_exist")
    mock_logger = mocker.Mock()
    mock_rmtree = mocker.patch("rs_workflows.dpr_flow.shutil.rmtree")

    clean_paths([nonexistent], mock_logger)

    mock_rmtree.assert_not_called()
    mock_logger.warning.assert_called_once()
    warning_msg = mock_logger.warning.call_args[0][0]
    assert "does not exist" in warning_msg
    assert nonexistent in warning_msg


def test_clean_paths_warns_and_skips_file_path(mocker, tmp_path):
    """
    Verify that clean_paths emits a warning and skips paths that point to a
    file rather than a directory (only directories are valid autoclean targets).
    """

    file_path = tmp_path / "not_a_dir.txt"
    file_path.write_text("content")

    mock_logger = mocker.Mock()
    mock_rmtree = mocker.patch("rs_workflows.dpr_flow.shutil.rmtree")

    clean_paths([str(file_path)], mock_logger)

    mock_rmtree.assert_not_called()
    mock_logger.warning.assert_called_once()
    warning_msg = mock_logger.warning.call_args[0][0]
    assert "expected directory but found file" in warning_msg


def test_clean_paths_warns_on_rmtree_exception(mocker, tmp_path):
    """
    Verify that clean_paths catches exceptions raised by shutil.rmtree,
    logs a warning instead of propagating the error, and continues processing
    subsequent paths.
    """

    dir_a = tmp_path / "dir_a"
    dir_b = tmp_path / "dir_b"
    dir_a.mkdir()
    dir_b.mkdir()

    mock_logger = mocker.Mock()
    mocker.patch(
        "rs_workflows.dpr_flow.shutil.rmtree",
        side_effect=[OSError("Permission denied"), None],
    )

    # Should not raise; exception is caught and warned
    clean_paths([str(dir_a), str(dir_b)], mock_logger)

    mock_logger.warning.assert_called_once()
    warning_msg = mock_logger.warning.call_args[0][0]
    assert "Autoclean failed" in warning_msg
    assert str(dir_a) in warning_msg


@pytest.mark.parametrize("processor", ["s1_l0", "s3_l0", "s3_l1_olci", "s3_l2_olci", "mockup"])
@pytest.mark.parametrize("station_properties", [{}, {"sat:acquisition_station": "SGS"}])
def test_update_eopf_assets_propagates_acquisition_station(mocker, processor, station_properties):
    """Every output inherits the input station, across processing levels."""
    env = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(id="output", path="s3://out")]
    mocker.patch("rs_workflows.dpr_flow.s3_list", return_value=["s3://out/a/.zattrs", "s3://out/b/.zattrs"])
    mock_zarr_groups(mocker, "s3://out/a", "s3://out/b")
    mocker.patch(
        "rs_workflows.dpr_flow.read_zarr_attributes",
        side_effect=lambda _: {
            "stac_discovery": {
                "properties": {"datetime": "2024-01-10T12:00:00Z", "product:type": "test"},
            },
        },
    )
    input_item = Item(
        id="source",
        geometry=None,
        bbox=None,
        datetime=datetime.datetime(2024, 1, 10, tzinfo=datetime.UTC),
        properties={"eopf:origin_datetime": "2024-01-10T12:00:00Z", **station_properties},
    )
    future = mocker.Mock()
    future.result.return_value = input_item
    stationless_future = mocker.Mock()
    stationless_future.result.return_value = Item(
        id="stationless",
        geometry=None,
        bbox=None,
        datetime=input_item.datetime,
        properties={"eopf:origin_datetime": "2024-01-10T12:00:00Z"},
    )
    get_item = mocker.patch(
        "rs_workflows.dpr_flow.catalog_flow.get_item.submit",
        side_effect=[stationless_future, future, stationless_future, future],
    )
    stationless_product = FlowInputProduct(name="other", item_id="stationless", collection_name="inputs")
    input_product = FlowInputProduct(name="source", item_id="source", collection_name="inputs")

    for _ in range(2):
        outputs = update_eopf_assets.fn(env, [stationless_product, input_product], payload, processor)
        assert len(outputs) == 2
        for output in outputs:
            properties = output.stac_item.to_dict()["properties"]
            if station_properties:
                assert properties["sat:acquisition_station"] == "SGS"
            else:
                assert "sat:acquisition_station" not in properties
        # Feed a generated product into the next processing step.
        future.result.return_value = outputs[0].stac_item

    assert get_item.call_count == 4
    future.result.assert_has_calls([mocker.call(), mocker.call()])


@pytest.mark.parametrize("has_inputs", [False, True])
def test_update_eopf_assets_without_outputs_does_not_fetch_inputs(mocker, has_inputs):
    """No catalog lookups are needed when there are no generated products."""
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    payload = mocker.Mock()
    payload.io.output_products = []
    get_item = mocker.patch("rs_workflows.dpr_flow.catalog_flow.get_item.submit")
    inputs = [FlowInputProduct(name="source", item_id="source", collection_name="inputs")] if has_inputs else []

    assert update_eopf_assets.fn(mocker.Mock(), inputs, payload, "s3_l0") == []
    get_item.assert_not_called()


@pytest.mark.parametrize("container", ["", "products/"])
@pytest.mark.parametrize("zarr_format", [2, 3])
def test_find_zarr_stores_with_zarr_library(tmp_path, container, zarr_format):
    """Identify Zarr v2 and v3 stores with the zarr library and ignore nested array/group metadata."""
    base = tmp_path / "output"
    product = base / f"{container}product"
    group = zarr.open_group(str(product), mode="w", zarr_format=zarr_format)
    group.create_group("measurements").create_array("data", shape=(2,), dtype="i4")
    (base / "not_a_product").mkdir()
    (base / "not_a_product" / "file.txt").write_text("not a Zarr store")
    files = [str(path) for path in sorted(base.rglob("*")) if path.is_file()]

    assert find_zarr_stores(files, str(base)) == [("product", str(product))]
    assert find_zarr_stores(files, str(product)) == [("product", str(product))]


@pytest.mark.parametrize("processor", [DprProcessor.S3L1OLCI, DprProcessor.S3L2OLCI, DprProcessor.S1L0, "mockup"])
@pytest.mark.parametrize("zarr_format", [2, 3])
def test_update_zarr_assets(mocker, tmp_path, processor, zarr_format):
    """Publish discovery metadata from both Zarr formats for every processor, read with the zarr library."""
    attributes = {
        "stac_discovery": {
            "properties": {"product:type": "S03OLCEFR", "datetime": "2025-06-12T02:12:12Z"},
            "geometry": None,
            "bbox": None,
        },
    }
    output = tmp_path / "output"
    product = output / "product"
    group = zarr.open_group(str(product), mode="w", zarr_format=zarr_format)
    group.attrs.update(attributes)
    group.create_group("measurements")
    metadata_name = ".zattrs" if zarr_format == 2 else "zarr.json"
    assert (product / metadata_name).is_file()

    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch(
        "rs_workflows.dpr_flow.s3_list",
        return_value=[str(path) for path in sorted(output.rglob("*")) if path.is_file()],
    )
    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(id="olci", path=str(output))]
    result = update_eopf_assets.fn(mocker.Mock(), [], payload, processor)
    assert len(result) == 1
    assert result[0].product_type == "S03OLCEFR"
    assert result[0].output_product_id == "olci"
    assert result[0].stac_item.assets["product"].href == str(product)


@pytest.mark.parametrize("processor", [DprProcessor.S3L1OLCI, DprProcessor.S3L2OLCI])
def test_olci_bands_are_published_on_zarr_asset(processor):
    """STAC 1.1 forbids bands in Item properties; preserve them on the asset."""
    bands = [{"name": "oa01", "eo:center_wavelength": 0.4}]
    feature = {
        "properties": {"datetime": "2025-06-12T02:12:12Z", "bands": bands},
        "geometry": None,
        "bbox": None,
    }
    item = create_stac_item(None, feature, "s3://bucket/product", "product", processor)
    published = item.to_dict()
    assert "bands" not in published["properties"]
    assert published["assets"]["product"]["bands"] == bands


@pytest.mark.parametrize("created", [None, "", "   ", "2026-11-16T12:00:00Z", "2026-11-16T12:00:00+00:00"])
def test_empty_creation_time_is_omitted(created):
    """Keep valid creation timestamps while dropping empty optional metadata."""
    feature = {
        "properties": {"datetime": "2020-01-21T05:09:11Z", "created": created},
        "geometry": None,
        "bbox": None,
    }
    item = create_stac_item(None, feature, "s3://bucket/product", "product", DprProcessor.S3L0)
    properties = item.to_dict()["properties"]
    if created is None or not created.strip():
        assert "created" not in properties
    else:
        assert properties["created"] == created
    assert properties["datetime"] == "2020-01-21T05:09:11Z"


@pytest.mark.parametrize(
    "text,expected",
    [
        (EDH_URL, EDH_URL_WITHOUT_CREDENTIALS),
        (
            f'{{"adfs": ["{EDH_URL}", "s3://bucket/etad"]}}',
            f'{{"adfs": ["{EDH_URL_WITHOUT_CREDENTIALS}", "s3://bucket/etad"]}}',
        ),
        ("https://user@host/path", "https://host/path"),
        ("s3://bucket/key@2x.png", "s3://bucket/key@2x.png"),
        ("mail me at user@example.com", "mail me at user@example.com"),
    ],
)
def test_remove_url_credentials(text, expected):
    """The user and password of the URLs are removed, the other '@' are kept."""
    assert remove_url_credentials(text) == expected


@pytest.mark.parametrize("zarr_format", [2, 3])
def test_remove_credentials_from_zarr_metadata(mocked_s3, tmp_path, zarr_format):
    """The credentials written by the processor in the attributes of its product and sub-products are removed."""
    product = tmp_path / "product.zarr"
    root = zarr.open_group(str(product), mode="w", zarr_format=zarr_format)
    history = {"Sentinel-1 ARD NRB Product": [{"adfs": [EDH_URL, "s3://bucket/etad"]}]}
    root.attrs.update({"processing_history": history, "stac_discovery": {"id": "P"}})
    tile = root.create_group("TILE")
    tile.attrs.update({"processing_history": history})
    tile.create_array("data", shape=(2,), dtype="int8")
    # Upload the product written by the processor
    mocked_s3.create_bucket(Bucket="my-bucket")
    keys = [f"out/{path.relative_to(tmp_path).as_posix()}" for path in sorted(product.rglob("*")) if path.is_file()]
    for key in keys:
        mocked_s3.upload_file(str(tmp_path / key.removeprefix("out/")), "my-bucket", key)
    files = [f"s3://my-bucket/{key}" for key in keys]

    cleaned = remove_credentials_from_zarr_metadata(files)

    metadata_name = ".zattrs" if zarr_format == 2 else "zarr.json"
    assert sorted(cleaned) == sorted(
        [f"s3://my-bucket/out/product.zarr/{metadata_name}", f"s3://my-bucket/out/product.zarr/TILE/{metadata_name}"],
    )
    # Download the cleaned product
    downloaded = tmp_path / "downloaded"
    for key in keys:
        (downloaded / key).parent.mkdir(parents=True, exist_ok=True)
        mocked_s3.download_file("my-bucket", key, str(downloaded / key))
        assert b"edh_key_secret" not in (downloaded / key).read_bytes()
    expected = {"Sentinel-1 ARD NRB Product": [{"adfs": [EDH_URL_WITHOUT_CREDENTIALS, "s3://bucket/etad"]}]}
    reopened = zarr.open_group(str(downloaded / "out" / "product.zarr"), mode="r")
    assert reopened.attrs["processing_history"] == expected
    assert reopened["TILE"].attrs["processing_history"] == expected
    # The files without credentials are not written again
    assert not remove_credentials_from_zarr_metadata(files)


def test_remove_credentials_from_zarr_metadata_on_s3(mocked_s3):
    """The metadata files are read and written in the object storage."""
    mocked_s3.create_bucket(Bucket="my-bucket")
    content = json.dumps({"attributes": {"processing_history": {"adfs": [EDH_URL]}}})
    mocked_s3.put_object(Bucket="my-bucket", Key="out/P.zarr/zarr.json", Body=content)
    mocked_s3.put_object(Bucket="my-bucket", Key="out/P.zarr/data/c/0", Body=b"\x00edh:x@")

    cleaned = remove_credentials_from_zarr_metadata(
        ["s3://my-bucket/out/P.zarr/zarr.json", "s3://my-bucket/out/P.zarr/data/c/0"],
    )

    assert cleaned == ["s3://my-bucket/out/P.zarr/zarr.json"]
    written = json.loads(mocked_s3.get_object(Bucket="my-bucket", Key="out/P.zarr/zarr.json")["Body"].read())
    assert written == {"attributes": {"processing_history": {"adfs": [EDH_URL_WITHOUT_CREDENTIALS]}}}
    # The data chunks are not read
    assert mocked_s3.get_object(Bucket="my-bucket", Key="out/P.zarr/data/c/0")["Body"].read() == b"\x00edh:x@"


def test_get_stac_extensions():
    """The extensions of the processor are kept once, with the published URL of the EOPF extension."""
    feature = {
        "stac_extensions": [
            "https://stac-extensions.github.io/eopf/v1.0.0/schema.json",
            "https://cs-si.github.io/eopf-stac-extension/v1.0.0/schema.json",
            "https://stac-extensions.github.io/eopf/v1.2.0/schema.json",
            "https://stac-extensions.github.io/sar/v1.2.0/schema.json",
            "https://stac-extensions.github.io/sar/v1.2.0/schema.json",
            None,
        ],
    }
    assert get_stac_extensions(feature) == [
        "https://cs-si.github.io/eopf-stac-extension/v1.2.0/schema.json",
        "https://stac-extensions.github.io/sar/v1.2.0/schema.json",
    ]
    assert not get_stac_extensions({})


def test_get_stac_extensions_acquisition_station():
    """The Satellite extension defines sat:acquisition_station since v1.2.0: it's upgraded, or added if missing."""
    feature = {
        "properties": {"sat:acquisition_station": "KSE"},
        "stac_extensions": [
            "https://stac-extensions.github.io/eo/v1.1.0/schema.json",
            "https://stac-extensions.github.io/sat/v1.1.0/schema.json",
            "https://stac-extensions.github.io/processing/v1.1.0/schema.json",
        ],
    }
    assert get_stac_extensions(feature) == [
        "https://stac-extensions.github.io/eo/v1.1.0/schema.json",
        "https://stac-extensions.github.io/sat/v1.2.0/schema.json",
        "https://stac-extensions.github.io/processing/v1.1.0/schema.json",
    ]
    feature["stac_extensions"] = ["https://stac-extensions.github.io/eo/v1.1.0/schema.json"]
    assert get_stac_extensions(feature) == [
        "https://stac-extensions.github.io/eo/v1.1.0/schema.json",
        "https://stac-extensions.github.io/sat/v1.2.0/schema.json",
    ]
    # Without the field, the version of the processor is kept
    feature = {"stac_extensions": ["https://stac-extensions.github.io/sat/v1.1.0/schema.json"]}
    assert get_stac_extensions(feature) == ["https://stac-extensions.github.io/sat/v1.1.0/schema.json"]


def test_build_sub_product_assets():
    """The sub-products of the stac_discovery are resolved in the Zarr product, if the processor wrote them."""
    zarr_location = "s3://b/out/uuid.zarr/"
    feature = {
        "assets": {
            "TILE_A": {"href": "./TILE_A", "type": "application/vnd+zarr"},
            "TILE_B": {"href": "TILE_B/", "roles": ["data", "overview"], "proj:code": "EPSG:32631"},
            "MISSING": {"href": "./MISSING"},
            "ABSOLUTE": {"href": "s3://other/TILE"},
            "PARENT": {"href": "../TILE"},
            "NO_HREF": {"type": "application/vnd+zarr"},
        },
    }
    files = [
        "s3://b/out/uuid.zarr/zarr.json",
        "s3://b/out/uuid.zarr/TILE_A/zarr.json",
        "s3://b/out/uuid.zarr/TILE_B/zarr.json",
        "s3://b/out/uuid.zarr/MISSING_NOT/zarr.json",
    ]

    assets = build_sub_product_assets(feature, zarr_location, files)

    assert {name: asset.to_dict() for name, asset in assets.items()} == {
        "TILE_A": {
            "href": "s3://b/out/uuid.zarr/TILE_A",
            "type": "application/vnd+zarr",
            "title": "TILE_A",
            "roles": ["data"],
        },
        "TILE_B": {
            "href": "s3://b/out/uuid.zarr/TILE_B",
            "type": "application/vnd+zarr",
            "title": "TILE_B",
            "roles": ["data", "overview"],
            "proj:code": "EPSG:32631",
        },
    }


@pytest.mark.parametrize("zarr_format", [2, 3])
def test_update_eopf_assets_from_stac_discovery(mocker, tmp_path, zarr_format):
    """The item has the product ID, extensions and sub-products given by the processor, and the credentials of the
    URLs are removed from the product before its publication."""
    remove_credentials = mocker.patch("rs_workflows.dpr_flow.remove_credentials_from_zarr_metadata", return_value=[])
    output = tmp_path / "s01siwnrb"
    product = output / "1234-uuid.zarr"
    root = zarr.open_group(str(product), mode="w", zarr_format=zarr_format)
    root.attrs.update(
        {
            "stac_discovery": {
                "id": "S01SIWNRB_20260408T174632_0027_C132_S286_00E6F6_DV",
                "stac_extensions": ["https://stac-extensions.github.io/sar/v1.2.0/schema.json"],
                "properties": {"product:type": "S01SIWNRB", "datetime": "2026-04-08T17:46:46Z"},
                "geometry": None,
                "bbox": None,
                "assets": {"TILE_31TCH": {"href": "./TILE_31TCH", "type": "application/vnd+zarr"}},
            },
        },
    )
    root.create_group("TILE_31TCH").create_array("vv", shape=(2,), dtype="int8")
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch("rs_workflows.dpr_flow.find_zarr_zip", return_value=None)
    output_files = [str(path) for path in sorted(output.rglob("*")) if path.is_file()]
    mocker.patch("rs_workflows.dpr_flow.s3_list", return_value=output_files)
    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(id="nrb", path=str(output))]

    (result,) = update_eopf_assets.fn(mocker.Mock(), [], payload, "s1_ard")

    remove_credentials.assert_called_once_with(output_files)

    item = result.stac_item
    assert item.id == "S01SIWNRB_20260408T174632_0027_C132_S286_00E6F6_DV"
    assert item.stac_extensions == ["https://stac-extensions.github.io/sar/v1.2.0/schema.json"]
    assert {name: asset.href for name, asset in item.assets.items()} == {
        "1234-uuid.zarr": str(product),
        "TILE_31TCH": f"{product}/TILE_31TCH",
    }


def test_update_eopf_assets_without_stac_discovery_id(mocker, tmp_path):
    """Without product ID given by the processor, the item ID is the name of the Zarr store."""
    output = tmp_path / "output"
    root = zarr.open_group(str(output / "product"), mode="w")
    root.attrs.update({"stac_discovery": {"properties": {"datetime": "2026-04-08T17:46:46Z"}, "geometry": None}})
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch(
        "rs_workflows.dpr_flow.s3_list",
        return_value=[str(path) for path in sorted(output.rglob("*")) if path.is_file()],
    )
    payload = mocker.Mock()
    payload.io.output_products = [mocker.Mock(id="out", path=str(output))]

    (result,) = update_eopf_assets.fn(mocker.Mock(), [], payload, "mockup")

    assert result.stac_item.id == "product"
    assert dpr_flow.get_stac_extensions({}) == result.stac_item.stac_extensions
