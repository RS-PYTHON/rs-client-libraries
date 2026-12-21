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

"""Test the Prefect workflows"""

import json
import typing
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
import pytest_responses  # pylint: disable=unused-import # noqa: F401 # used to avoid adding @responses.activate
import responses
from pystac import Asset, Item, ItemCollection
from starlette import status

from rs_client.stac import catalog_client
from rs_common import prefect_utils
from rs_workflows import (
    aux_flow,
    cadip_flow,
    catalog_flow,
    on_demand_processing,
    prip_flow,
)
from rs_workflows.flow_utils import (
    AuxiliaryProductMapping,
    AuxiliarySource,
    DprProcessedItemMetadata,
    DprProcessIn,
    FlowEnvArgs,
    FlowGeneratedProduct,
    FlowInputProduct,
    ProcessingMode,
)
from rs_workflows.payload_generator import RSPY_CATALOG_BUCKET
from tests.conftest import (
    COLLECTION_ID,
    MOCKED_BUCKET,
    MOCKED_RSPY_WEBSITE,
    OWNER_ID,
)
from tests.test_utils import setup_worklow_test_env

CONFIG_DIR = Path(__file__).parent / "resources"


##################
# Mock variables #
##################

JUPYTERHUB_API_TOKEN = "JUPYTERHUB_API_TOKEN"
DASK_GATEWAY_ADDRESS = "DASK_GATEWAY_ADDRESS"
DASK_CLUSTER_LABEL = "DASK_CLUSTER_LABEL"
DASK_CLUSTER_INSTANCE = "dask-gateway.test-cluster-instance"
DASK_GATEWAY_PUBLIC = "http://test-dask-gateway-public"

MAP_PRODUCT_TO_COLLECTION = [
    {"name": "S03OLCL0_", "product_type": "S1_GRD", "collection_name": "OUTPUT_GRD_COLLECTION"},
    {"name": "S03OLCL0_", "product_type": "S2_NTC", "collection_name": "OUTPUT_NTC_COLLECTION"},
]

##################
# Mock functions #
##################


@pytest.fixture(name="mocked_tasktable")
def _mocked_tasktable():
    """Mock the mockup processor tasktable"""
    with open(CONFIG_DIR / "tasktable.json", encoding="utf-8") as f:
        responses.get(
            url=f"{MOCKED_RSPY_WEBSITE}/dpr/processes/mockup?"
            f"jupyter_token={JUPYTERHUB_API_TOKEN}"
            f"&dask_gateway_address={DASK_GATEWAY_ADDRESS}"
            f"&cluster_label={DASK_CLUSTER_LABEL}"
            f"&cluster_instance={DASK_CLUSTER_INSTANCE}",
            json=json.load(f),
            status=status.HTTP_200_OK,
        )


@pytest.fixture(autouse=True)
def mock_record_performance_indicators(mocker):
    """
    Auto-applied fixture that mocks the Prefect task `record_performance_indicators`
    so that no real DB or side effects are triggered during tests.
    """
    fake_task = MagicMock()
    fake_task.fn = MagicMock()
    mocker.patch("rs_workflows.dpr_flow.record_performance_indicators", fake_task, create=True)

    return fake_task


#############
# DPR flows #
#############


@typing.no_type_check
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mocked_stac_catalog_search_inside_collection",
    [["auxip", "catalog"]],
    indirect=True,
    ids=[""],
)
@pytest.mark.parametrize("mocked_dpr_response", ["mockup"], indirect=True, ids=[""])
async def test_dpr_processing(
    monkeypatch,
    mocker,
    mocked_s3,
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, /...
    mocked_stac_catalog_get_collection,  # /catalog/collections[/...]
    mocked_stac_catalog_search_inside_collection,  # /auxip/search[/...], /catalog/search[/...]
    mocked_staging_response,  # /processes/staging/execution, /jobs/{job_id}
    mocked_tasktable,  # /dpr/processes/mockup?...
    mocked_dpr_response,  # /dpr/processes/mockup/execution, /dpr/jobs/{job_id}
    mocked_processor_output,
    storage_configuration,
):  # pylint: disable=unused-argument
    """Test the dpr_processing flow"""

    #########
    # Mocks #
    #########

    # Spy/patch artifact creation to assert keys
    artifact_mock = AsyncMock()
    mocker.patch.object(on_demand_processing, "acreate_markdown_artifact", artifact_mock)

    # The output collections exist
    check_collections = mocker.patch.object(on_demand_processing.catalog_flow, "check_collections_exist", AsyncMock())

    # Mock posting of the items in the catalog
    item_collections = [col["collection_name"] for col in MAP_PRODUCT_TO_COLLECTION]
    for result_collection_id in item_collections:
        responses.post(
            f"{MOCKED_RSPY_WEBSITE}/catalog/collections/{OWNER_ID}:{result_collection_id}/items",
            json={"status": status.HTTP_200_OK},
            status=status.HTTP_200_OK,
        )

    # Spy on function calls
    spy_add_item = mocker.spy(catalog_client.CatalogClient, "add_item")
    spy_s3_upload_bytes = mocker.spy(prefect_utils, "s3_upload_bytes")
    spy_s3_delete = mocker.spy(prefect_utils, "s3_delete")
    monkeypatch.setenv("RSPY_HOST_OSAM", "https://dummy-osam")
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[["*", "*", "*", "90", RSPY_CATALOG_BUCKET]],
    )
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, f"s3://{MOCKED_BUCKET}/S1CADUS"),
    )

    ################
    # Init and run #
    ################

    # Save env vars in prefect secret blocks
    await setup_worklow_test_env(
        {
            "JUPYTERHUB_API_TOKEN": JUPYTERHUB_API_TOKEN,
            "DASK_GATEWAY_ADDRESS": DASK_GATEWAY_ADDRESS,
            "DASK_GATEWAY_PUBLIC": DASK_GATEWAY_PUBLIC,
            "RSPY_HOST_OSAM": "https://dummy-osam",
        },
    )

    # build realistic input
    dpr_input = DprProcessIn(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        processor_name="mockup",
        processor_version="1.0",
        pipeline="mockup_full",
        dask_cluster_label=DASK_CLUSTER_LABEL,
        dask_cluster_instance=DASK_CLUSTER_INSTANCE,
        input_products=[
            {
                "name": "S1CADUS",
                "item_id": "S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732.EOF",
                "collection_name": COLLECTION_ID,
            },
        ],
        generated_product_to_collection_identifier=MAP_PRODUCT_TO_COLLECTION,  # type: ignore
        auxiliary_product_to_collection_identifier=[{"product_type": "*", "collection_name": COLLECTION_ID}],
        processing_mode=[ProcessingMode.NRT],  # type: ignore[list-item]
        start_datetime=datetime(2023, 10, 3, 11, 0, 0, tzinfo=timezone.utc),
        end_datetime=datetime(2025, 10, 3, 11, 0, 0, tzinfo=timezone.utc),
        satellite="S1A",
        s3_payload_file=f"s3://{MOCKED_BUCKET}/payload.yaml",
    )

    # run the flow
    published_items = await on_demand_processing.dpr_processing(dpr_input)

    ###########
    # Asserts #
    ###########

    # The output collections are checked first
    check_collections.assert_awaited_once()
    assert check_collections.call_args.args[1] == ["OUTPUT_GRD_COLLECTION", "OUTPUT_NTC_COLLECTION"]

    # catalog_client.CatalogClient.add_item is the last step of the flow.
    # We check that it was called with the expected items, generated by the processor.
    _, expected_items = mocked_processor_output

    # Expect the processing metadata added at publication and the UUID in each asset href.
    output_uuid = "00000000-0000-0000-0000-000000000001"
    expected_rs_version = version("rs-client-libraries")
    for item in expected_items.values():
        item["properties"]["eopf:origin_datetime"] = "2026-01-01T00:00:00Z"
        item["properties"]["processing:facility"] = "Reference System"
        item["properties"]["processing:software"] = {"rs-python": expected_rs_version}
        item["stac_extensions"] = ["https://stac-extensions.github.io/processing/v1.2.0/schema.json"]
        # The href must include the UUID generated by payload_generator
        product_name = next(iter(item["assets"]))
        old_href = item["assets"][product_name]["href"]
        # wanted: s3://.../OUTPUT_COLLECTION/UUID/product_name
        base_path = old_href.rsplit("/", 1)[0]
        item["assets"][product_name]["href"] = f"{base_path}/{output_uuid}/{product_name}"

    result_collection_ids = []
    result_items = {}
    for i in range(len(expected_items)):
        _, result_collection_id, result_item = spy_add_item.call_args_list[i][0]
        result_collection_ids.append(result_collection_id)
        result_items[result_item.id] = result_item.to_dict()

    assert sorted(result_collection_ids) == sorted([col["collection_name"] for col in MAP_PRODUCT_TO_COLLECTION])
    assert {item["id"] for item in published_items} == set(result_items)

    links = result_items["S1A_20240101_GRD"]["links"]
    assert any(link["rel"] == "derived_from" for link in links)

    assert any(link["rel"] == "processing-execution" for link in links)

    for item in result_items.values():
        item.pop("links", None)

    for item in expected_items.values():
        item.pop("links", None)

    result_items = json.loads(json.dumps(result_items))
    assert result_items == expected_items

    # --- verify the payload was uploaded in memory to the expected destination ---
    upload_calls = spy_s3_upload_bytes.call_args_list
    assert len(upload_calls) == 1
    args = upload_calls[0].args
    assert isinstance(args[0], bytes)  # in-memory payload contents
    assert args[1] == dpr_input.s3_payload_file  # destination S3 path

    # --- verify s3_delete was called with the payload file ---
    delete_calls = spy_s3_delete.call_args_list  # pylint: disable=no-member
    assert len(delete_calls) == 1
    args = delete_calls[0].args
    assert args[0] == dpr_input.s3_payload_file  # destination S3 path for payload file

    # Verify the two artifact calls use the correct keys
    keys = [c.kwargs.get("key") for c in artifact_mock.await_args_list]
    assert artifact_mock.await_count == 4
    assert keys == ["dpr-task-table", "aux-cql2-filter", "aux-cql2-filter", "dpr-payload"]


@pytest.mark.asyncio
async def test_normalize_archived_auxip_items_updates_collection_and_catalog(mocker):
    """Normalized archived items should replace collection entries and be persisted to the catalog."""
    item_a = Item(id="item-a", geometry=None, bbox=None, datetime=datetime.now(timezone.utc), properties={})
    item_a.add_asset("archive.zip", Asset(href="s3://bucket/path/archive.zip"))
    item_b = Item(id="item-b", geometry=None, bbox=None, datetime=datetime.now(timezone.utc), properties={})
    item_b.add_asset("plain.bin", Asset(href="s3://bucket/path/plain.bin"))
    item_collection = ItemCollection([item_a, item_b])

    normalized_item = Item(id="item-a", geometry=None, bbox=None, datetime=datetime.now(timezone.utc), properties={})
    normalized_item.add_asset("archive", Asset(href="s3://bucket/path/archive/file"))

    future_mock = MagicMock()
    future_mock.result.return_value = normalized_item
    submit_mock = MagicMock(return_value=future_mock)
    mocker.patch.object(on_demand_processing.aux_flow.aux_unzip_decompress_task, "submit", submit_mock)

    catalog_client_mock = MagicMock()
    flow_env_mock = MagicMock()
    flow_env_mock.rs_client.get_catalog_client.return_value = catalog_client_mock
    mocker.patch.object(on_demand_processing, "FlowEnv", MagicMock(return_value=flow_env_mock))

    dpr_input = MagicMock()
    dpr_input.env = FlowEnvArgs(owner_id=OWNER_ID)

    result = await on_demand_processing._normalize_archived_aux_items(  # pylint: disable=protected-access
        item_collection,
        dpr_input,
    )

    assert result is item_collection
    assert result.items[0] is normalized_item
    assert result.items[1].id == item_b.id
    assert result.items[1].assets["plain.bin"].href == item_b.assets["plain.bin"].href
    assert submit_mock.call_count == 1
    submitted_item = submit_mock.call_args.args[0]
    assert submitted_item.id == item_a.id
    assert submitted_item.assets["archive.zip"].href == item_a.assets["archive.zip"].href
    catalog_client_mock.update_item.assert_called_once_with(normalized_item)


@pytest.mark.asyncio
async def test_normalize_archived_auxip_items_wraps_catalog_update_errors(mocker):
    """Catalog update failures should be wrapped with the task-specific RuntimeError."""
    item = Item(id="item-a", geometry=None, bbox=None, datetime=datetime.now(timezone.utc), properties={})
    item.add_asset("archive.zip", Asset(href="s3://bucket/path/archive.zip"))
    item_collection = ItemCollection([item])

    normalized_item = Item(id="item-a", geometry=None, bbox=None, datetime=datetime.now(timezone.utc), properties={})
    normalized_item.add_asset("archive", Asset(href="s3://bucket/path/archive/file"))

    future_mock = MagicMock()
    future_mock.result.return_value = normalized_item
    submit_mock = MagicMock(return_value=future_mock)
    mocker.patch.object(on_demand_processing.aux_flow.aux_unzip_decompress_task, "submit", submit_mock)

    catalog_client_mock = MagicMock()
    catalog_client_mock.update_item.side_effect = ValueError("boom")
    flow_env_mock = MagicMock()
    flow_env_mock.rs_client.get_catalog_client.return_value = catalog_client_mock
    mocker.patch.object(on_demand_processing, "FlowEnv", MagicMock(return_value=flow_env_mock))

    dpr_input = MagicMock()
    dpr_input.env = FlowEnvArgs(owner_id=OWNER_ID)

    with pytest.raises(RuntimeError, match="Error while trying to update the item collection"):
        await on_demand_processing._normalize_archived_aux_items(  # pylint: disable=protected-access
            item_collection,
            dpr_input,
        )


@pytest.mark.parametrize("named_io", [False, True])
def test_resolve_specific_input_product_stac_items_nominal(mocker, named_io):
    """
    Nominal case:
    - multiplicity = one_per_input
    - exactly one referenced input product
    - regex matches at least one STAC asset
    """

    # --- Mock logger ---
    mock_logger = MagicMock()
    mocker.patch(
        "rs_workflows.on_demand_processing.get_logger",
        return_value=mock_logger,
    )

    # Mock STAC resolution to return different paths
    mocker.patch(
        "rs_workflows.on_demand_processing.resolve_stac_input_path",
        side_effect=[
            ("item1", "s3://path/to/item1"),
            ("item2", "s3://path/to/item2"),
        ],
    )

    # --- Mock RS client / catalog ---
    mock_catalog = MagicMock()
    mock_rs_client = MagicMock()
    mock_rs_client.get_catalog_client.return_value = mock_catalog

    # --- Input ADFS ---
    input_adfs = {
        "name": "ADFS_INPUT",
    }

    # --- Task table ---
    task_table: dict[str, typing.Any] = {
        "io": {
            "adfs": [
                {
                    "name": "ADFS_INPUT",
                    "folder_multiplicity": "one_per_input",
                    "alternatives": [
                        {
                            "order": 1,
                            "timeout_seconds": 0,
                            "query": {
                                "name": "LatestValCover",
                                "parameters": {
                                    "product_type": "SOMETHING",
                                    "start_datetime": "{S1CADUS.start_datetime}",
                                    "end_datetime": "{S1CADUS.end_datetime}",
                                    "satellite": "{S1CADUS.platform}",
                                    "dTa": 0,
                                    "dTb": 0,
                                },
                            },
                        },
                    ],
                },
            ],
            "input": [
                {
                    "name": "S1CADUS",
                    "reader_params": {"regex": r".*item\d"},
                },
            ],
        },
    }

    if named_io:
        task_table["io"] = {
            entry["name"]: {key: value for key, value in entry.items() if key != "name"}
            for entries in task_table["io"].values()
            for entry in entries
        }

    # --- Unit config ---
    unit = {
        "input_products": [
            {"name": "S1CADUS"},
        ],
    }

    # --- Provided input products ---
    provided_input_products = [
        FlowInputProduct(name="S1CADUS", collection_name="stac_collection", item_id="item1"),
        FlowInputProduct(name="S1CADUS", collection_name="stac_collection", item_id="item2"),
    ]

    # --- Call ---
    ref_name, items = on_demand_processing.resolve_specific_input_product_stac_items(
        input_adfs,
        task_table,
        unit,
        provided_input_products,
        mock_rs_client,
    )

    # --- Assertions ---
    assert ref_name == "S1CADUS"
    assert items == ["item1", "item2"]

    mock_logger.info.assert_any_call("ADFS multiplicity 'one_per_input' refers to input 'S1CADUS'")


async def test_dpr_processing_raises_on_unstaged_adf(
    mocker,
    mocked_tasktable,  # /dpr/processes/mockup?...
):  # pylint: disable=unused-argument
    """The flow should raise ValueError when an ADF could not be staged (status=False)."""

    #########
    # Mocks #
    #########

    class PrefectFutureFailStub:  # pylint: disable=too-few-public-methods
        """Mock future that returns a failed ADF staging result to trigger ValueError."""

        def result(self):
            """Return [(False, ItemCollection([...]))] with an item that has one asset."""
            it = Item(
                id="unstaged1",
                properties={"product:type": "AUX_MOCK"},
                geometry={},
                bbox=[],
                datetime=datetime.now(),
            )
            it.add_asset("data", Asset(href=f"s3://{MOCKED_BUCKET}/unstaged1.bin"))
            return ("ADFS_NAME", "file", (False, ItemCollection([it])))

    class ProcessInputAdfsTaskFailMock(Mock):
        """Mock of process_input_adfs to force status=False in the flow."""

        def submit(self, *_, **__):
            """Return a PrefectFutureFailStub."""
            return PrefectFutureFailStub()

    mocker.patch.object(on_demand_processing, "process_input_adfs", ProcessInputAdfsTaskFailMock())
    mocker.patch.object(on_demand_processing.catalog_flow, "check_collections_exist", AsyncMock())

    ################
    # Init and run #
    ################

    await setup_worklow_test_env(
        {
            "JUPYTERHUB_API_TOKEN": JUPYTERHUB_API_TOKEN,
            "DASK_GATEWAY_ADDRESS": DASK_GATEWAY_ADDRESS,
            "DASK_GATEWAY_EOPF_MOCKUP_PUBLIC": DASK_GATEWAY_PUBLIC,
        },
    )

    dpr_input = DprProcessIn(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        processor_name="mockup",
        processor_version="1.0",
        pipeline="mockup_full",
        dask_cluster_label=DASK_CLUSTER_LABEL,
        dask_cluster_instance=DASK_CLUSTER_INSTANCE,
        input_products=[
            FlowInputProduct(name="input_name", item_id="stac_item_id", collection_name="collection_name"),
        ],
        generated_product_to_collection_identifier=[
            FlowGeneratedProduct(
                name="output_folder",
                product_type="AUX_MOCK",
                collection_name="CATALOG_COLLECTION_ID",
            ),
        ],
        auxiliary_product_to_collection_identifier=[
            AuxiliaryProductMapping(product_type="*", collection_name=COLLECTION_ID),
        ],
        processing_mode=["nrt"],  # type: ignore[list-item]
        start_datetime=datetime(2023, 10, 3, 11, 0, 0, tzinfo=timezone.utc),
        end_datetime=datetime(2025, 10, 3, 11, 0, 0, tzinfo=timezone.utc),
        satellite="S1A",
        s3_payload_file=f"s3://{MOCKED_BUCKET}/payload.yaml",
    )
    with pytest.raises(ValueError, match="was not correctly staged"):
        await on_demand_processing.dpr_processing(dpr_input)


async def test_dpr_processing_fails_first_on_missing_collection(mocker):
    """The flow fails at the very beginning when an output collection is missing, before reading the task table."""
    check_collections = mocker.patch.object(
        on_demand_processing.catalog_flow,
        "check_collections_exist",
        AsyncMock(side_effect=ValueError("❌ The following catalog collections are missing")),
    )
    flow_env = MagicMock()
    mocker.patch.object(on_demand_processing, "FlowEnv", return_value=flow_env)

    dpr_input = DprProcessIn(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        processor_name="mockup",
        processor_version="1.0",
        pipeline="mockup_full",
        dask_cluster_label=DASK_CLUSTER_LABEL,
        input_products=[FlowInputProduct(name="S3ACADUS", item_id="session", collection_name="s03-cadip-session")],
        generated_product_to_collection_identifier=[FlowGeneratedProduct(name="S03SRAL0C", product_type="S03SRAL0C")],
        auxiliary_product_to_collection_identifier=[
            AuxiliaryProductMapping(product_type="AX___OSF_AX", collection_name="s00_adf_osfax"),
        ],
        processing_mode=["nrt"],  # type: ignore[list-item]
        satellite="S3A",
        s3_payload_file=f"s3://{MOCKED_BUCKET}/payload.yaml",
    )
    with pytest.raises(ValueError, match="catalog collections are missing"):
        await on_demand_processing.dpr_processing.fn(dpr_input)

    # The collection is searched in lowercase, and the processing is not started
    assert check_collections.call_args.args == (flow_env, ["s03sral0c"])
    flow_env.rs_client.get_dpr_client.assert_not_called()


@pytest.mark.parametrize(
    "mocked_stac_catalog_search_inside_collection",
    [["cadip"]],
    indirect=True,
    ids=[""],
)
async def test_on_demand_cadip_staging(
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, ...
    mocked_stac_catalog_search_inside_collection,  # /cadip/search[/...]
    mocked_staging_response,  # /processes/staging/execution, /jobs/{job_id}
):  # pylint: disable=unused-argument
    """Test the on_demand_cadip_staging flow"""
    await setup_worklow_test_env()
    await cadip_flow.on_demand_cadip_staging(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        # values come from the mocked_stac_catalog_search_inside_collection fixture
        cadip_collection_identifier="S1_L1",
        session_identifier="DCS_01_S1A_20200105072204051312_ch1_DSDB_00000.raw",
        catalog_collection_identifier="catalog_collection_identifier",
    )


@pytest.mark.parametrize(
    "mocked_stac_catalog_search_inside_collection",
    [["auxip", "catalog"]],
    indirect=True,
    ids=[""],
)
async def test_on_demand_auxip_staging(
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, ...
    mocked_stac_catalog_search_inside_collection,  # /auxip/search[/...], /catalog/search[/...]
    mocked_staging_response,  # /processes/staging/execution, /jobs/{job_id}
    mocked_stac_catalog_get_collection,  # /catalog/collections/...
):  # pylint: disable=unused-argument
    """Test the on_demand_auxip_staging flow"""
    await setup_worklow_test_env()
    await aux_flow.on_demand_aux_staging(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        start_datetime="2024-05-27T09:44:09.509000Z",
        end_datetime="2024-05-27T09:44:19.509000Z",
        product_type="AUX_PP2",
        # value comes from the mocked_stac_catalog_search_inside_collection fixture
        catalog_collection_identifier="S1_L1",
    )


@pytest.mark.parametrize(
    "mocked_stac_catalog_search_inside_collection",
    [["prip"]],
    indirect=True,
    ids=[""],
)
async def test_on_demand_prip_staging(
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, ...
    mocked_stac_catalog_search_inside_collection,  # /prip/search[/...]
    mocked_staging_response,  # /processes/staging/execution, /jobs/{job_id}
):  # pylint: disable=unused-argument
    """Test the on_demand_prip_staging flow"""
    await setup_worklow_test_env()
    await prip_flow.on_demand_prip_staging(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        start_datetime="2024-05-27T09:44:09.509000Z",
        end_datetime="2024-05-27T09:44:19.509000Z",
        product_type="S2MSI1C",
        prip_collection="prip-collection",
        catalog_collection_identifier="catalog_collection_identifier",
    )


async def test_catalog_search(
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, ...
    mocked_stac_catalog_search_inside_collection,  # /catalog/search[/...]
):  # pylint: disable=unused-argument
    """Test the catalog_search flow"""
    await setup_worklow_test_env()
    await catalog_flow.catalog_search(env=FlowEnvArgs(owner_id=OWNER_ID), catalog_cql2={"filter": {}})


@pytest.mark.asyncio
async def test_publish_skips_when_no_matching_output_collection(
    mocker,
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, ...
):  # pylint: disable=unused-argument
    """Test: no matching output product -> item skipped"""
    await setup_worklow_test_env()
    env = FlowEnvArgs(owner_id=OWNER_ID)
    spy_add_item = mocker.spy(catalog_client.CatalogClient, "add_item")

    catalog_collection_identifier = [
        FlowGeneratedProduct(name="INVALID", product_type="INVALID", collection_name="COLL_GRD"),
    ]

    items = [
        DprProcessedItemMetadata(
            stac_item=Item(
                **{  # type: ignore
                    "id": "item1",
                    "properties": {
                        "product:type": "S1_GRD",
                        "datetime": "2024-01-01T00:00:00Z",
                        "instruments": ["instrument1"],
                    },
                    "datetime": datetime(2024, 1, 1, tzinfo=timezone.utc),
                    "geometry": None,
                    "bbox": None,
                },
            ),
            product_type="S1_GRD",
            output_product_id="item1",
        ),
    ]

    mock_logger = mocker.patch("rs_workflows.catalog_flow.get_logger").return_value
    with pytest.raises(catalog_flow.CatalogPublishError, match=r"\['item1'\]") as error:
        await catalog_flow.publish.fn(env, catalog_collection_identifier, items)
    spy_add_item.assert_not_called()
    assert error.value.published_items == []
    assert "Could not find a collection to publish the stac_item from" in mock_logger.error.call_args[0][0]


@pytest.mark.parametrize("mandatory", [False, True])
async def test_process_input_adfs_without_result(mocker, mandatory):
    """When no alternative returns staged data, an optional ADFS is skipped and a mandatory one raises."""
    mocker.patch("rs_workflows.on_demand_processing.get_logger", return_value=MagicMock())
    mocker.patch.object(on_demand_processing, "_stage_input_adfs_alternative", new=AsyncMock(return_value=None))
    input_adfs = {"name": "ETAD", "mandatory": mandatory, "alternatives": [{"order": 1}]}

    if mandatory:
        with pytest.raises(RuntimeError, match="did not return any result"):
            await on_demand_processing.process_input_adfs.fn(input_adfs, MagicMock(), {})
    else:
        assert await on_demand_processing.process_input_adfs.fn(input_adfs, MagicMock(), {}) is None


async def test_process_input_adfs_skips_failed_alternative(mocker):
    """A failed alternative is skipped: the next one is tried, and its staged data is returned."""
    logger = mocker.patch("rs_workflows.on_demand_processing.get_logger", return_value=MagicMock()).return_value
    staged = ("ORBIT", "folder", (True, ItemCollection([])))
    stage = mocker.patch.object(
        on_demand_processing,
        "_stage_input_adfs_alternative",
        new=AsyncMock(side_effect=[None, RuntimeError("search rejected"), staged]),
    )
    input_adfs = {"name": "ORBIT", "mandatory": False, "alternatives": [{"order": 1}, {"order": 2}, {"order": 3}]}

    assert await on_demand_processing.process_input_adfs.fn(input_adfs, MagicMock(), {}) == staged
    assert stage.await_count == 3
    assert "Alternative 2 of the adfs input ORBIT failed" in logger.warning.call_args[0][0]


@pytest.mark.parametrize("mandatory", [False, True])
async def test_process_input_adfs_raises_first_error(mocker, mandatory):
    """When no alternative returns staged data, the error of the first failed alternative is raised."""
    mocker.patch("rs_workflows.on_demand_processing.get_logger", return_value=MagicMock())
    mocker.patch.object(
        on_demand_processing,
        "_stage_input_adfs_alternative",
        new=AsyncMock(side_effect=[RuntimeError("first error"), None, ValueError("second error")]),
    )
    input_adfs = {"name": "ORBIT", "mandatory": mandatory, "alternatives": [{"order": 1}, {"order": 2}, {"order": 3}]}

    with pytest.raises(RuntimeError, match="first error"):
        await on_demand_processing.process_input_adfs.fn(input_adfs, MagicMock(), {})


@pytest.mark.parametrize(
    "product_type, expected",
    [
        # A mapped product type uses its mapping
        ("AUX_POEORB", ("s1-aux_poeorb", AuxiliarySource.AUXIP)),
        # An ADFS searched without product type (the DEM by item ID) uses the wildcard mapping to the EarthDataHub
        ("*", ("copernicus-dem", AuxiliarySource.EARTHDATAHUB)),
        # A named product type is not searched in the EarthDataHub: the default collection is used
        ("AUX_MOEORB", ("sentinel-1c-aux-AUX_MOEORB", AuxiliarySource.AUXIP)),
    ],
)
def test_select_aux_collection_and_source_earthdatahub_wildcard(product_type, expected):
    """The wildcard mapping to the EarthDataHub is only used for the ADFS searched without product type."""
    dpr_input = MagicMock(
        satellite="sentinel-1c",
        auxiliary_product_to_collection_identifier=[
            AuxiliaryProductMapping(product_type="AUX_POEORB", collection_name="s1-aux_poeorb"),
            AuxiliaryProductMapping(
                product_type="*",
                collection_name="copernicus-dem",
                source=AuxiliarySource.EARTHDATAHUB,
            ),
        ],
    )
    assert on_demand_processing.select_aux_collection_and_source(dpr_input, product_type) == (*expected, None)


def test_select_aux_collection_and_source_wildcard():
    """A wildcard mapping to another source is used for all the product types that are not mapped."""
    dpr_input = MagicMock(
        satellite="sentinel-3a",
        auxiliary_product_to_collection_identifier=[
            AuxiliaryProductMapping(product_type="*", collection_name="s03-aux"),
        ],
    )
    assert on_demand_processing.select_aux_collection_and_source(dpr_input, "AX___FRO_AX") == (
        "s03-aux",
        AuxiliarySource.AUXIP,
        None,
    )


@pytest.mark.parametrize("parameter", ["product_type", "satellite", "start_datetime"])
@pytest.mark.parametrize("value", [None, "None", "Null", "NULL", "undefined", "nil", "NaN", "N/A", "  null  ", ""])
def test_render_aux_cql2_rejects_null_query_parameters(parameter, value):
    """Queries reject missing or null values for any required filter parameter."""
    task_table = {
        "queries": [
            {
                "name": "LatestValCover",
                "parameters": ["product_type", "satellite", "start_datetime"],
                "stac": {"filter": {"op": "=", "args": [{"property": "platform"}, "{satellite}"]}},
            },
        ],
    }
    parameters = {"product_type": "AUX", "satellite": "sentinel-1a", "start_datetime": "2026-01-01T00:00:00Z"}
    parameters[parameter] = value
    alternative = {"query": {"name": "LatestValCover", "parameters": parameters}}

    with pytest.raises(ValueError, match=f"property '{parameter}' with value"):
        on_demand_processing.render_aux_cql2(alternative, task_table, input_adfs_name="FPO")


def test_render_aux_cql2_rejects_undefined_query_parameter():
    """A missing query parameter is rejected instead of leaving an unresolved filter."""
    task_table = {
        "queries": [
            {
                "name": "LatestValCover",
                "parameters": ["product_type", "start_datetime"],
                "stac": {"filter": {"op": "=", "args": [{"property": "platform"}, "{satellite}"]}},
            },
        ],
    }
    alternative = {"query": {"name": "LatestValCover", "parameters": {"product_type": "AUX"}}}

    with pytest.raises(ValueError, match="property 'start_datetime' with value None"):
        on_demand_processing.render_aux_cql2(alternative, task_table, input_adfs_name="FPO")


def test_build_and_generate_payload_skips_reference_db(mocker):
    """The S1-ARD REFERENCE_DB input ADFS is never staged."""
    mocker.patch.object(on_demand_processing.jsonschema, "validate")
    mocker.patch.object(on_demand_processing, "replace_external_variables", side_effect=lambda tt, _: tt)
    unit_list = [{"input_adfs": [{"name": "REFERENCE_DB"}]}]
    mocker.patch.object(on_demand_processing, "build_unit_list", return_value=unit_list)
    process_mock = mocker.patch.object(on_demand_processing, "process_input_adfs")
    generate_mock = mocker.patch.object(on_demand_processing, "generate_payload")

    dpr_input = MagicMock(pipeline="SLC__1_NRB__1", processing_mode=None)
    _, source_items = on_demand_processing.build_and_generate_payload(
        MagicMock(),
        MagicMock(),
        {},
        dpr_input,
        MagicMock(),
    )

    process_mock.submit.assert_not_called()
    generate_mock.submit.assert_called_once()
    assert generate_mock.submit.call_args.args[2] == []
    assert not source_items


@pytest.mark.parametrize("different_context", [None, "definition", "input"])
def test_build_and_generate_payload_reuses_adfs_across_units(mocker, different_context):
    """Stage shared AUX once while keeping different queries and input items separate."""
    mocker.patch.object(on_demand_processing.jsonschema, "validate")
    mocker.patch.object(on_demand_processing, "replace_external_variables", side_effect=lambda tt, _: tt)
    render_mock = mocker.patch.object(on_demand_processing, "render_aux_cql2")
    osf = {"name": "osf", "type": "file", "alternatives": [{"query": {"parameters": {"dTa": 6000}}}]}
    other_osf = json.loads(json.dumps(osf))
    if different_context == "definition":
        other_osf["alternatives"][0]["query"]["parameters"]["dTa"] = 7000
    fro = {"name": "fro", "type": "file"}
    units = [{"input_adfs": [osf, fro]}, {"input_adfs": [other_osf, fro]}]
    mocker.patch.object(on_demand_processing, "build_unit_list", return_value=units)
    item = Item("input-1", None, None, datetime(2020, 1, 1, tzinfo=timezone.utc), {})
    other_item = item.clone()
    other_item.id = "input-2"
    contexts: list[tuple[str | None, list[Item | None]]] = [(None, [None])] * 4
    if different_context == "input":
        contexts = [("source", [item]), (None, [None]), ("source", [other_item]), (None, [None])]
    mocker.patch.object(
        on_demand_processing,
        "resolve_specific_input_product_stac_items",
        side_effect=contexts,
    )
    process_mock = mocker.patch.object(on_demand_processing, "process_input_adfs")

    def staged_result(adf, *_args):
        staged = Item(adf["name"], None, None, datetime(2020, 1, 1, tzinfo=timezone.utc), {})
        staged.add_asset("data", Asset(f"s3://bucket/{adf['name']}.EOF"))
        return MagicMock(result=Mock(return_value=(adf["name"], "file", (True, ItemCollection([staged])))))

    process_mock.submit.side_effect = staged_result
    generate_mock = mocker.patch.object(on_demand_processing, "generate_payload")
    dpr_input = MagicMock(pipeline="S3_L0", processing_mode=None)
    _, sources = on_demand_processing.build_and_generate_payload(
        MagicMock(),
        MagicMock(),
        {},
        dpr_input,
        MagicMock(),
    )

    expected_osf_calls = 1 if different_context is None else 2
    assert render_mock.call_count == expected_osf_calls
    assert [call.args[0]["name"] for call in process_mock.submit.call_args_list].count("osf") == expected_osf_calls
    assert [call.args[0]["name"] for call in process_mock.submit.call_args_list].count("fro") == 1
    assert len(sources["osf"]) == expected_osf_calls
    assert len(sources["fro"]) == 1
    assert set(generate_mock.submit.call_args.args[2]) == {
        ("osf", "file", "s3://bucket/osf.EOF"),
        ("fro", "file", "s3://bucket/fro.EOF"),
    }
    assert generate_mock.submit.call_args.args[1] == units


def test_build_and_generate_payload_skips_inactive_adfs(mocker):
    """Disabled PUs keep chunk defaults but cannot trigger mandatory ADF searches."""
    mocker.patch.object(on_demand_processing.jsonschema, "validate")
    mocker.patch.object(on_demand_processing, "replace_external_variables")
    units = [
        {
            "name": "MergeAndConsolidation.10",
            "active": False,
            "parameters": {"isp_chunk_size": {"S03OLC_IG": 10000}},
            "input_adfs": [{"name": "mandatory_unused_adf", "mandatory": True}],
        },
    ]
    mocker.patch.object(on_demand_processing, "build_unit_list", return_value=units)
    resolve = mocker.patch.object(on_demand_processing, "resolve_specific_input_product_stac_items")
    stage = mocker.patch.object(on_demand_processing, "process_input_adfs")
    generate = mocker.patch.object(on_demand_processing, "generate_payload")
    _, sources = on_demand_processing.build_and_generate_payload(
        MagicMock(),
        MagicMock(),
        {},
        MagicMock(pipeline="s3_l0_cadu_apid", processing_mode=None),
        MagicMock(),
    )
    resolve.assert_not_called()
    stage.submit.assert_not_called()
    assert generate.submit.call_args.args[1] == units
    assert generate.submit.call_args.args[2] == []
    assert not sources


def test_build_and_generate_payload_validates_adfs_before_submitting_tasks(mocker):
    """Invalid ADFS filters fail before any processing task starts."""
    mocker.patch.object(on_demand_processing.jsonschema, "validate")
    mocker.patch.object(on_demand_processing, "replace_external_variables", side_effect=lambda tt, _: tt)
    input_adfs = {
        "name": "FPO",
        "alternatives": [
            {"query": {"name": "LatestValCover", "parameters": {"product_type": "MPL_ORBPRE", "satellite": "None"}}},
        ],
    }
    mocker.patch.object(on_demand_processing, "build_unit_list", return_value=[{"input_adfs": [input_adfs]}])
    mocker.patch.object(
        on_demand_processing,
        "resolve_specific_input_product_stac_items",
        return_value=(None, [None]),
    )
    process_mock = mocker.patch.object(on_demand_processing, "process_input_adfs")
    task_table = {
        "queries": [
            {
                "name": "LatestValCover",
                "parameters": ["product_type", "satellite"],
                "stac": {"filter": {"op": "=", "args": [{"property": "platform"}, "{satellite}"]}},
            },
        ],
    }

    with pytest.raises(
        ValueError,
        match="Invalid filter for ADF input 'FPO' using query 'LatestValCover': property 'satellite' with value 'None'",
    ):
        on_demand_processing.build_and_generate_payload(
            MagicMock(),
            MagicMock(),
            task_table,
            MagicMock(pipeline="pipeline", processing_mode=None),
            MagicMock(),
        )

    process_mock.submit.assert_not_called()


@pytest.mark.parametrize(
    "href, expected",
    [
        (
            "http://rs-server-catalog.processing.svc/catalog/collections/owner:s01siwslc/items/SLC.zarr?a=1",
            "/catalog/collections/owner:s01siwslc/items/SLC.zarr?a=1",
        ),
        (
            "https://earthdatahub.destine.eu/api/stac/v1/collections/copernicus-dem/items/GLO-30",
            "https://earthdatahub.destine.eu/api/stac/v1/collections/copernicus-dem/items/GLO-30",
        ),
    ],
)
def test_lineage_href(href, expected):
    """The href of a catalog item is made relative, the one of an external STAC item is kept."""
    assert on_demand_processing.lineage_href(href) == expected
