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

from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, Mock, call
from uuid import uuid4

import pytest
from prefect.client.schemas.objects import FlowRun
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


def test_staging_request_item_id():
    """The item ID is the last part of the STAC item URL."""
    assert deployments.StagingRequest(f"{CDSE}/sentinel-1-slc/items/slc_1/", "s1-l1-iw-slc").item_id == "slc_1"


async def test_stage_sequentially(mocker):
    """The missing products are staged one after the other, and each item is yielded as soon as it is staged."""
    flow_runs = [Mock(spec=FlowRun, id=uuid4()) for _ in range(2)]
    run_ids = [flow_run.id for flow_run in flow_runs]
    events = []

    async def start_run(**kwargs):
        events.append(f"start {kwargs['flow_run_name']}")
        return flow_runs.pop(0)

    async def wait_run(_flow_run_id, description, **_kwargs):
        events.append(f"end {description}")

    arun_deployment = mocker.patch.object(deployments, "arun_deployment", new=AsyncMock(side_effect=start_run))
    wait_flow_run = mocker.patch.object(deployments, "wait_flow_run", new=AsyncMock(side_effect=wait_run))
    # etad_1 is already staged, the others are in the catalog after their staging
    catalog_client = _catalog_client({"etad_1": [True], "etad_2": [False, True], "slc_1": [False, True]})

    staged = []
    async for item in deployments.stage_sequentially(
        catalog_client,
        [
            deployments.StagingRequest(f"{CDSE}/sentinel-1-etad/items/etad_1", "s1-l1-iw-etad", ["product"]),
            deployments.StagingRequest(f"{CDSE}/sentinel-1-etad/items/etad_2", "s1-l1-iw-etad", ["product"]),
            deployments.StagingRequest(f"{CDSE}/sentinel-1-slc/items/slc_1", "s1-l1-iw-slc"),
        ],
        ENV,
        wait_interval=timedelta(0),
    ):
        events.append(f"yield {item.id}")
        staged.append(item.id)

    assert staged == ["etad_1", "etad_2", "slc_1"]
    # Each staging starts after the end of the previous one, and each item is yielded before the next staging
    assert events == [
        "yield etad_1",
        "start stage-etad_2",
        "end Staging of etad_2",
        "yield etad_2",
        "start stage-slc_1",
        "end Staging of slc_1",
        "yield slc_1",
    ]
    catalog_client.get_items.assert_any_call("s1-l1-iw-etad", ["etad_1"], owner_id="copernicus")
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
        "flow_run_name": "stage-etad_2",
        "timeout": 0,
    }
    assert second.kwargs["parameters"]["asset_names"] is None
    assert wait_flow_run.await_args_list == [
        call(run_ids[0], "Staging of etad_2", poll_interval=timedelta(0)),
        call(run_ids[1], "Staging of slc_1", poll_interval=timedelta(0)),
    ]


async def test_stage_sequentially_errors(mocker):
    """Raise an error if a staging run fails, or if the product is not in the catalog after its staging."""
    arun_deployment = mocker.patch.object(
        deployments,
        "arun_deployment",
        new=AsyncMock(return_value=Mock(spec=FlowRun, id=uuid4())),
    )
    request = deployments.StagingRequest(f"{CDSE}/sentinel-1-slc/items/slc_1", "s1-l1-iw-slc")

    # The error of the staging run is raised, the next products are not staged
    mocker.patch.object(
        deployments,
        "wait_flow_run",
        new=AsyncMock(side_effect=RuntimeError("Staging of slc_1 ended in the 'Failed' state")),
    )
    with pytest.raises(RuntimeError, match="Staging of slc_1 ended in the 'Failed' state"):
        async for _ in deployments.stage_sequentially(_catalog_client({}), [request, request], ENV):
            pass
    assert arun_deployment.await_count == 1

    mocker.patch.object(deployments, "wait_flow_run", new=AsyncMock())
    with pytest.raises(RuntimeError, match="The staging of 'slc_1' is completed but the product is not in"):
        async for _ in deployments.stage_sequentially(_catalog_client({}), [request], ENV):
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
