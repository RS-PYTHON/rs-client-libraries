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
Run the deployed RS-Python Prefect flows from a notebook or a script, e.g. to stage products from an external STAC
catalog then convert them to Zarr.

Use rs_common.prefect_utils.wait_flow_run to wait for the end of a flow run started without waiting for it.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta

from prefect.client.schemas.objects import FlowRun
from prefect.deployments import arun_deployment
from pystac import Item

from rs_client.stac.catalog_client import CatalogClient
from rs_common.prefect_utils import flow_run_url, wait_flow_run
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
    """

    stac_input: str
    collection: str
    asset_names: list[str] | None = None

    @property
    def item_id(self) -> str:
        """ID of the staged item: the last part of the STAC item URL."""
        return self.stac_input.rstrip("/").rsplit("/", 1)[-1]


async def stage_sequentially(  # pylint: disable=too-many-arguments
    catalog_client: CatalogClient,
    staging_requests: list[StagingRequest],
    env: FlowEnvArgs,
    *,
    deployment: str = STAGING_DEPLOYMENT,
    poll_interval: int = 10,
    wait_interval: timedelta = timedelta(seconds=5),
) -> AsyncIterator[Item]:
    """
    Stage the products one after the other, with one run of the generic staging flow per product, and yield the
    catalog item of each product as soon as it is staged, e.g. to start its processing while the next products are
    staged.

    A single product is downloaded at a time, so that the external service doesn't reject concurrent downloads
    (e.g. HTTP 429 Too Many Requests from the CDSE), and the staging of the next product starts as soon as the
    previous one ends, whatever the size of the products. The next staging starts when the caller asks for the next
    item: the processing of each yielded item must not wait for the end of a long task.

    The products already in their catalog collection are not staged again, their item is yielded immediately, so it
    can be called again after an error to stage only the missing products.

    Args:
        catalog_client: Client of the catalog where the products are staged.
        staging_requests: The products to stage, in the order of their staging.
        env: Environment of the staging flow runs: owner of the catalog collections, caller...
        deployment: Prefect deployment of the generic staging flow.
        poll_interval: Delay between two checks of the staging job by the flow, in seconds.
        wait_interval: Delay between two checks of the state of the staging flow run.

    Raises:
        RuntimeError: If a staging run is not completed (failed, crashed, cancelled...), or if the product is not in
            the catalog after its staging.
    """
    logger = get_logger()
    for request in staging_requests:

        # Products already staged: not staged again
        item = _get_item(catalog_client, request.collection, request.item_id, env.owner_id)
        if item is not None:
            logger.info(f"Already staged in {request.collection!r}: {request.item_id}")
            yield item
            continue

        # Start the staging flow run, then wait for its end before staging the next product
        flow_run = await arun_deployment(
            name=deployment,
            parameters={
                "env": env.model_dump(mode="json", exclude_unset=True),
                "stac_input": request.stac_input,
                "catalog_collection_identifier": request.collection,
                "asset_names": request.asset_names,
                "poll_interval": poll_interval,
            },
            flow_run_name=f"stage-{request.item_id}",
            timeout=0,
        )
        logger.info(f"Staging of {request.item_id}: {flow_run_url(flow_run.id)}")
        await wait_flow_run(flow_run.id, f"Staging of {request.item_id}", poll_interval=wait_interval)

        # The run is completed: the product is in the catalog now
        item = _get_item(catalog_client, request.collection, request.item_id, env.owner_id)
        if item is None:
            raise RuntimeError(
                f"The staging of {request.item_id!r} is completed but the product is not in {request.collection!r}: "
                f"{flow_run_url(flow_run.id)}",
            )
        yield item


def _get_item(catalog_client: CatalogClient, collection: str, item_id: str, owner_id: str | None) -> Item | None:
    """Return an item of a catalog collection, None if it is not in the catalog."""
    return next(iter(catalog_client.get_items(collection, [item_id], owner_id=owner_id)), None)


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
