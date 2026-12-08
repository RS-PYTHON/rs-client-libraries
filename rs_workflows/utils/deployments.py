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

"""
Run the deployed RS-Python Prefect flows from a notebook or a script, without waiting for them, e.g. to stage
products from an external STAC catalog then convert them to Zarr.

Use rs_common.prefect_utils.wait_flow_run to wait for the end of a flow run.
"""

import asyncio
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from uuid import UUID

from prefect.client.orchestration import get_client
from prefect.client.schemas.objects import FlowRun
from prefect.deployments import arun_deployment
from pystac import Item

from rs_client.stac.catalog_client import CatalogClient
from rs_common.prefect_utils import flow_run_url
from rs_workflows.flow_utils import ConversionIn, FlowEnvArgs, FlowGeneratedProduct
from rs_workflows.utils.prefect import get_logger

# Prefect deployments of the generic staging flow and of the SAFE to Zarr conversion flow
STAGING_DEPLOYMENT = "stage-generic/Stage Generic"
CONVERSION_DEPLOYMENT = "convert-safe/Convert SAFE"


@dataclass
class StagingRequest:
    """
    A product to stage in the catalog with the generic staging flow.

    Attributes:
        stac_input: URL of the STAC item of the product, e.g. in the CDSE STAC catalog:
            https://stac.dataspace.copernicus.eu/v1/collections/<collection>/items/<item ID>
        collection: Catalog collection where the product is staged.
        asset_names: Assets to stage. Default: all the assets.
        interval: Delay between the start of this staging run and the start of the next one, depending on the size
            of the product, so that the external service doesn't reject too many concurrent downloads
            (e.g. HTTP 429 Too Many Requests).
    """

    stac_input: str
    collection: str
    asset_names: list[str] | None = None
    interval: timedelta = field(default_factory=lambda: timedelta(minutes=1))

    @property
    def item_id(self) -> str:
        """ID of the staged item: the last part of the STAC item URL."""
        return self.stac_input.rstrip("/").rsplit("/", 1)[-1]


async def schedule_staging(  # pylint: disable=too-many-arguments
    catalog_client: CatalogClient,
    staging_requests: list[StagingRequest],
    env: FlowEnvArgs,
    *,
    start: datetime | None = None,
    deployment: str = STAGING_DEPLOYMENT,
    poll_interval: int = 10,
) -> dict[str, FlowRun]:
    """
    Schedule one run of the generic staging flow per product, spaced by the interval of each product, without waiting
    for them. The products already in their catalog collection are skipped, so it can be called again to stage only
    the missing products.

    Args:
        catalog_client: Client of the catalog where the products are staged.
        staging_requests: The products to stage, in the order of the staging runs.
        env: Environment of the staging flow runs: owner of the catalog collections, caller...
        start: Start time of the first staging run. Default: now.
        deployment: Prefect deployment of the generic staging flow.
        poll_interval: Delay between two checks of the staging job by the flow, in seconds.

    Returns:
        The scheduled flow run of each product to stage, by item ID.
    """
    logger = get_logger()
    scheduled_runs: dict[str, FlowRun] = {}
    scheduled_time = start or datetime.now(timezone.utc)
    for request in staging_requests:

        # Skip the products that are already staged
        if catalog_client.has_item(request.collection, request.item_id, owner_id=env.owner_id):
            logger.info(f"Already staged in {request.collection!r}: {request.item_id}")
            continue

        # Schedule the flow run and return immediately (timeout=0) without waiting for it
        flow_run = await arun_deployment(
            name=deployment,
            parameters={
                "env": env.model_dump(mode="json", exclude_unset=True),
                "stac_input": request.stac_input,
                "catalog_collection_identifier": request.collection,
                "asset_names": request.asset_names,
                "poll_interval": poll_interval,
            },
            scheduled_time=scheduled_time,
            flow_run_name=f"stage-{request.item_id}",
            timeout=0,
        )
        scheduled_runs[request.item_id] = flow_run
        logger.info(
            f"Staging of {request.item_id} scheduled at {scheduled_time:%Y-%m-%d %H:%M:%S %Z}: "
            f"{flow_run_url(flow_run.id)}",
        )
        scheduled_time += request.interval
    return scheduled_runs


async def wait_staged_items(
    catalog_client: CatalogClient,
    collection: str,
    item_ids: list[str],
    staging_runs: Mapping[str, FlowRun | UUID | str],
    *,
    owner_id: str | None = None,
    poll_interval: timedelta = timedelta(minutes=1),
) -> AsyncIterator[Item]:
    """
    Yield the item of each product as soon as it is in its catalog collection, in the order of their staging, e.g. to
    start the processing of each product without waiting for the staging of the others.

    Args:
        catalog_client: Client of the catalog where the products are staged.
        collection: Catalog collection where the products are staged.
        item_ids: IDs of the staged items.
        staging_runs: Staging flow run (or its ID) of the products not staged yet, by item ID, e.g. returned by
            schedule_staging.
        owner_id: Owner of the catalog collection. Default: the owner of the catalog client.
        poll_interval: Delay between two checks of the staging runs.

    Raises:
        RuntimeError: If a product is not staged and has no staging run, or if its staging run is not completed,
            or if the product is not in the catalog after its staging.
    """
    logger = get_logger()
    pending = list(item_ids)
    async with get_client() as client:
        while pending:
            for item_id in list(pending):
                item = next(iter(catalog_client.get_items(collection, [item_id], owner_id=owner_id)), None)

                # Not staged yet: check the state of its staging run
                if item is None:
                    if item_id not in staging_runs:
                        raise RuntimeError(
                            f"{item_id!r} is not staged in {collection!r} and its staging is not scheduled",
                        )
                    staging_run = staging_runs[item_id]
                    flow_run_id = staging_run.id if isinstance(staging_run, FlowRun) else UUID(str(staging_run))
                    flow_run = await client.read_flow_run(flow_run_id)
                    if not (flow_run.state and flow_run.state.is_final()):
                        continue
                    if not flow_run.state.is_completed():
                        raise RuntimeError(
                            f"The staging of {item_id!r} ended in the {flow_run.state_name!r} state: "
                            f"{flow_run_url(flow_run_id)}",
                        )
                    # The run is completed: the product is in the catalog now
                    item = next(iter(catalog_client.get_items(collection, [item_id], owner_id=owner_id)), None)
                    if item is None:
                        raise RuntimeError(
                            f"The staging of {item_id!r} is completed but the product is not in {collection!r}: "
                            f"{flow_run_url(flow_run_id)}",
                        )

                pending.remove(item_id)
                yield item

            if pending:
                logger.info(f"Wait for the staging of {len(pending)} product(s) in {collection!r}...")
                await asyncio.sleep(poll_interval.total_seconds())


async def start_safe_conversion(  # pylint: disable=too-many-arguments
    staged_item: Item,
    env: FlowEnvArgs,
    generated_product: FlowGeneratedProduct,
    dask_cluster_label: str,
    *,
    dask_cluster_instance: str | None = None,
    deployment: str = CONVERSION_DEPLOYMENT,
) -> FlowRun:
    """
    Start the conversion of a SAFE product staged in the catalog to Zarr, with the 'convert-safe' flow, without
    waiting for it. The flow reads the SAFE product from the catalog, without staging it again.

    The converted product is stored in the collection of the generated product, with the item ID given by
    rs_workflows.on_demand_conversion.converted_item_id.

    Args:
        staged_item: Catalog item of the staged SAFE product.
        env: Environment of the conversion flow run: owner of the catalog collections, caller...
        generated_product: Product type and collection of the converted product.
        dask_cluster_label: Label of the Dask cluster of the conversion.
        dask_cluster_instance: Instance of the Dask cluster of the conversion.
        deployment: Prefect deployment of the conversion flow.

    Returns:
        The flow run of the conversion.

    Raises:
        ValueError: If the item has no self link, i.e. was not read from the catalog.
    """
    stac_input = staged_item.get_self_href()
    if not stac_input:
        raise ValueError(f"The staged item {staged_item.id!r} has no self link: it must be read from the catalog")
    conversion_input = ConversionIn(
        env=env,
        # Item of our catalog: the flow converts the SAFE product already staged, without downloading it again
        stac_input=stac_input,
        generated_product_to_collection_identifier=generated_product,
        dask_cluster_label=dask_cluster_label,
        dask_cluster_instance=dask_cluster_instance,
    )
    flow_run = await arun_deployment(
        name=deployment,
        parameters={"conversion_input": conversion_input.model_dump(mode="json", exclude_unset=True)},
        flow_run_name=f"convert-{staged_item.id}",
        timeout=0,
    )
    get_logger().info(f"Conversion of {staged_item.id}: {flow_run_url(flow_run.id)}")
    return flow_run
