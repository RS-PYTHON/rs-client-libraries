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

"""Code shared by the Sentinel-3 OLCI processing flows."""

from typing import Any, Literal

from rs_workflows.catalog_flow import CatalogPublishError
from rs_workflows.flow_utils import FlowEnvArgs, FlowInputProduct, WorkflowType
from rs_workflows.on_demand.common.events import emit_quicklook_event
from rs_workflows.utils.dpr import ProcessorSettings, call_dpr_flow


async def process_olci(
    level: Literal["l1", "l2"],
    env_args: FlowEnvArgs,
    settings: ProcessorSettings,
    input_products: list[FlowInputProduct],
    external_variables: dict[str, Any],
    workflow: WorkflowType,
) -> list[dict[str, Any]]:
    """
    Run the OLCI processing of a level, then request the quicklooks of the generated products.

    When some products are not published, the quicklooks of the published ones are requested, then the error is
    raised.
    """
    try:
        products = await call_dpr_flow(
            env=env_args,
            settings=settings,
            input_products=input_products,
            external_variables=external_variables,
            workflow=workflow,
        )
    except CatalogPublishError as error:
        emit_olci_quicklook_event(level, env_args.owner_id, error.published_items)
        raise
    emit_olci_quicklook_event(level, env_args.owner_id, products)
    return products


def emit_olci_quicklook_event(
    level: Literal["l1", "l2"],
    owner_id: str,
    products: list[dict[str, Any]],
) -> None:
    """Request quicklooks for published OLCI products, linked to the current flow run."""
    emit_quicklook_event(
        f"rs-python.s3-{level}.quicklook-inputs-ready",
        f"rs-python.s3-{level}-result",
        f"S3 OLCI {level.upper()} products",
        owner_id,
        products,
    )
