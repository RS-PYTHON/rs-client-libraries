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

"""Unit tests for the helpers that run the deployed Prefect flows."""

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest
from prefect.client.schemas.objects import FlowRun
from prefect.states import Completed, Failed, Running
from pystac import Item

from rs_workflows.flow_utils import FlowEnvArgs, FlowGeneratedProduct
from rs_workflows.utils import deployments

CDSE = "https://stac.dataspace.copernicus.eu/v1/collections"
ENV = FlowEnvArgs(owner_id="copernicus", called_by="notebook.ipynb")


@pytest.fixture(name="prefect_url", autouse=True)
def prefect_url_(monkeypatch, mocker):
    """Set the Prefect UI URL and mock the logger."""
    monkeypatch.setenv("RSPY_PREFECT_URL", "https://prefect")
    mocker.patch.object(deployments, "get_logger", return_value=MagicMock())


def _item(item_id: str) -> Item:
    """Return a catalog item."""
    item = Item(id=item_id, geometry=None, bbox=None, datetime=datetime(2026, 1, 1), properties={})
    item.set_self_href(f"https://rs-server/catalog/collections/copernicus:s1-l1-iw-slc/items/{item_id}")
    return item


def _catalog_client(staged: dict[str, list[bool]]) -> Mock:
    """
    Return a mocked catalog client: staged gives, for each item ID, whether it is in the catalog at each successive
    read (the last value is kept).
    """
    catalog_client = Mock()

    def get_items(_collection, item_ids, **_kwargs):
        item_id = item_ids[0]
        states = staged.get(item_id, [False])
        in_catalog = states.pop(0) if len(states) > 1 else states[0]
        return iter([_item(item_id)] if in_catalog else [])

    catalog_client.get_items.side_effect = get_items
    catalog_client.has_item.side_effect = lambda collection, item_id, **kwargs: any(
        get_items(collection, [item_id], **kwargs),
    )
    return catalog_client


def _mock_prefect_client(mocker, flow_runs: dict) -> Mock:
    """Mock the Prefect client to return the successive states of each flow run, by flow run ID."""
    client = Mock()

    async def read_flow_run(flow_run_id):
        states = flow_runs[flow_run_id]
        state = states.pop(0) if len(states) > 1 else states[0]
        return Mock(id=flow_run_id, state=state, state_name=state.name)

    client.read_flow_run = AsyncMock(side_effect=read_flow_run)
    context = Mock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=None)
    mocker.patch.object(deployments, "get_client", return_value=context)
    return client


def test_staging_request_item_id():
    """The item ID is the last part of the STAC item URL."""
    assert deployments.StagingRequest(f"{CDSE}/sentinel-1-slc/items/slc_1/", "s1-l1-iw-slc").item_id == "slc_1"


async def test_schedule_staging(mocker):
    """One staging run is scheduled per missing product, spaced by the interval of each product."""
    flow_runs = [Mock(spec=FlowRun, id=uuid4()) for _ in range(2)]
    arun_deployment = mocker.patch.object(deployments, "arun_deployment", new=AsyncMock(side_effect=flow_runs))
    catalog_client = _catalog_client({"etad_1": [True]})
    start = datetime(2026, 12, 8, 10, tzinfo=timezone.utc)

    scheduled = await deployments.schedule_staging(
        catalog_client,
        [
            # Already staged: skipped
            deployments.StagingRequest(f"{CDSE}/sentinel-1-etad/items/etad_1", "s1-l1-iw-etad", ["product"]),
            deployments.StagingRequest(
                f"{CDSE}/sentinel-1-etad/items/etad_2",
                "s1-l1-iw-etad",
                ["product"],
                interval=timedelta(minutes=1),
            ),
            deployments.StagingRequest(
                f"{CDSE}/sentinel-1-slc/items/slc_1",
                "s1-l1-iw-slc",
                interval=timedelta(minutes=20),
            ),
        ],
        ENV,
        start=start,
    )

    assert scheduled == {"etad_2": flow_runs[0], "slc_1": flow_runs[1]}
    catalog_client.has_item.assert_any_call("s1-l1-iw-etad", "etad_1", owner_id="copernicus")
    assert arun_deployment.await_count == 2
    first, second = arun_deployment.await_args_list
    assert first.kwargs == {
        "name": deployments.STAGING_DEPLOYMENT,
        "parameters": {
            "env": {"owner_id": "copernicus", "called_by": "notebook.ipynb"},
            "stac_input": f"{CDSE}/sentinel-1-etad/items/etad_2",
            "catalog_collection_identifier": "s1-l1-iw-etad",
            "asset_names": ["product"],
            "poll_interval": 10,
        },
        "scheduled_time": start,
        "flow_run_name": "stage-etad_2",
        "timeout": 0,
    }
    assert second.kwargs["scheduled_time"] == start + timedelta(minutes=1)
    assert second.kwargs["parameters"]["asset_names"] is None


async def test_wait_staged_items(mocker):
    """Each item is yielded as soon as it is staged, in the order of their staging."""
    slc_1_run, slc_2_run = uuid4(), uuid4()
    # slc_0 is already staged, slc_1 is staged at the 2nd check, slc_2 at the 3rd check
    catalog_client = _catalog_client(
        {"slc_0": [True], "slc_1": [False, False, True], "slc_2": [False, False, False, True]},
    )
    staging_runs = {"slc_1": Mock(spec=FlowRun, id=slc_1_run), "slc_2": str(slc_2_run)}
    # The run IDs can also be given as strings
    _mock_prefect_client(
        mocker,
        {slc_1_run: [Running(), Completed()], slc_2_run: [Running(), Running(), Completed()]},
    )

    staged = [
        item.id
        async for item in deployments.wait_staged_items(
            catalog_client,
            "s1-l1-iw-slc",
            ["slc_0", "slc_1", "slc_2"],
            staging_runs,
            poll_interval=timedelta(0),
        )
    ]

    assert staged == ["slc_0", "slc_1", "slc_2"]


async def test_wait_staged_items_errors(mocker):
    """Raise an error if a product is not staged and has no staging run, or if its staging fails."""
    catalog_client = _catalog_client({})

    with pytest.raises(RuntimeError, match="'slc_1' is not staged in 's1-l1-iw-slc' and its staging is not scheduled"):
        async for _ in deployments.wait_staged_items(catalog_client, "s1-l1-iw-slc", ["slc_1"], {}):
            pass

    failed_run = uuid4()
    _mock_prefect_client(mocker, {failed_run: [Failed()]})
    with pytest.raises(RuntimeError, match=f"ended in the 'Failed' state: https://prefect/runs/flow-run/{failed_run}"):
        async for _ in deployments.wait_staged_items(catalog_client, "s1-l1-iw-slc", ["slc_1"], {"slc_1": failed_run}):
            pass

    completed_run = uuid4()
    _mock_prefect_client(mocker, {completed_run: [Completed()]})
    with pytest.raises(RuntimeError, match="The staging of 'slc_1' is completed but the product is not in"):
        async for _ in deployments.wait_staged_items(
            catalog_client,
            "s1-l1-iw-slc",
            ["slc_1"],
            {"slc_1": completed_run},
        ):
            pass


async def test_start_safe_conversion(mocker):
    """The conversion flow reads the SAFE product staged in the catalog."""
    flow_run = Mock(spec=FlowRun, id=uuid4())
    arun_deployment = mocker.patch.object(deployments, "arun_deployment", new=AsyncMock(return_value=flow_run))

    result = await deployments.start_safe_conversion(
        _item("slc_1"),
        ENV,
        FlowGeneratedProduct(name="S01SIWSLC", product_type="S01SIWSLC", collection_name="s01siwslc"),
        "dask-cpm3",
        dask_cluster_instance="instance",
    )

    assert result is flow_run
    arun_deployment.assert_awaited_once_with(
        name=deployments.CONVERSION_DEPLOYMENT,
        parameters={
            "conversion_input": {
                "env": {"owner_id": "copernicus", "called_by": "notebook.ipynb"},
                "stac_input": "https://rs-server/catalog/collections/copernicus:s1-l1-iw-slc/items/slc_1",
                "generated_product_to_collection_identifier": {
                    "name": "S01SIWSLC",
                    "product_type": "S01SIWSLC",
                    "collection_name": "s01siwslc",
                },
                "dask_cluster_label": "dask-cpm3",
                "dask_cluster_instance": "instance",
            },
        },
        flow_run_name="convert-slc_1",
        timeout=0,
    )


async def test_start_safe_conversion_without_self_link():
    """The staged item must be read from the catalog, to give its href to the conversion flow."""
    item = Item(id="slc_1", geometry=None, bbox=None, datetime=datetime(2026, 1, 1), properties={})
    with pytest.raises(ValueError, match="The staged item 'slc_1' has no self link"):
        await deployments.start_safe_conversion(item, ENV, FlowGeneratedProduct(name="a", product_type="A"), "dask")
