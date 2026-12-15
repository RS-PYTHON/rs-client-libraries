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
Chain of the Prefect flow runs that follow a flow run in the systematic processing, e.g. all the processing that
follows a Level-0 processing: the flow runs started by the automations from the events emitted by a flow run (product
events, quicklook events, state changes...), then the flow runs started from their events, and so on, with their
sub-flow runs. See docs/doc/advanced/systematic-processing.md.

The flow runs started by an automation are found in the `prefect.automation.action.executed` events of Prefect, that
link the event that triggered the automation to the flow run that it created.

Use add_chain_timing to add the duration of their steps to a rs_workflows.utils.flow_timing.ScenarioTiming, e.g. to
draw them with rs_workflows.utils.timing_plots.
"""

from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from prefect.client.orchestration import PrefectClient
from prefect.client.schemas.filters import (
    FlowFilter,
    FlowFilterName,
    FlowRunFilter,
    FlowRunFilterId,
    FlowRunFilterParentFlowRunId,
    FlowRunFilterState,
    FlowRunFilterStateType,
)
from prefect.client.schemas.objects import FlowRun, StateType
from prefect.client.schemas.sorting import FlowRunSort
from prefect.events.filters import (
    EventAnyResourceFilter,
    EventFilter,
    EventNameFilter,
    EventOccurredFilter,
    EventRelatedFilter,
)
from prefect.events.schemas.events import ReceivedEvent

from rs_workflows.utils.flow_timing import (
    Category,
    ScenarioTiming,
    Step,
    format_duration,
    read_all,
)
from rs_workflows.utils.prefect import get_logger

# Event of an automation that ran its action, e.g. created a flow run, related to the event that triggered it
AUTOMATION_EXECUTED_EVENT = "prefect.automation.action.executed"
TRIGGERING_EVENT_ROLE = "triggering-event"
FLOW_RUN_ROLE = "flow-run"
# Events of a flow run that cannot trigger an automation of the chain: the states of its tasks, and the automations
# that created it
IGNORED_EVENT_PREFIXES = ["prefect.task-run.", "prefect.automation."]
# Maximum number of events read by a request to the Prefect API
EVENTS_PAGE_SIZE = 50
# Margin before the start of a flow run, to read its events: the clocks of the services can differ
EVENTS_MARGIN = timedelta(minutes=5)

# How a flow run of the chain is started, when it is not started by an event
ROOT = "root"
SUBFLOW = "sub-flow"


@dataclass
class ChainRun:  # pylint: disable=too-many-instance-attributes
    """A flow run of a chain, with how it was started and what it generated."""

    flow_run: FlowRun
    flow_name: str
    # Flow run of the chain that started it, by an event or as a sub-flow run, None for the root
    parent: "ChainRun | None" = None
    # Name of the event that started it, SUBFLOW for a sub-flow run, ROOT for the root
    trigger: str = ROOT
    # Payload of the event that started it
    trigger_payload: dict[str, Any] = field(default_factory=dict)
    # STAC items (id, collection, properties) of the products of its product events
    products: list[dict[str, Any]] = field(default_factory=list)
    children: list["ChainRun"] = field(default_factory=list)

    @property
    def depth(self) -> int:
        """Number of flow runs from the root to this one."""
        return self.parent.depth + 1 if self.parent else 0

    @property
    def trigger_items(self) -> list[dict[str, Any]]:
        """
        Catalog items given by the event that started the flow run: its product (product events), or its published
        items (quicklook events), with their id and collection.
        """
        if product := self.trigger_payload.get("product"):
            return [product]
        return list(self.trigger_payload.get("published_items") or [])

    def walk(self) -> Iterator["ChainRun"]:
        """Yield this flow run, then the flow runs that follow it, depth first, e.g. to print the chain as a tree."""
        yield self
        for child in self.children:
            yield from child.walk()

    def __str__(self) -> str:
        """Flow and name of the flow run, indented by its depth, with its state, duration, products and trigger."""
        start, end = self.flow_run.start_time, self.flow_run.end_time
        duration = f", {format_duration(end - start)}" if start and end else ""
        products = f", {len(self.products)} product(s)" if self.products else ""
        return (
            f"{'    ' * self.depth}{self.flow_name}/{self.flow_run.name} "
            f"({self.flow_run.state_name or '?'}{duration}{products}) <- {self.trigger}"
        )


async def latest_completed_run_of_flow(client: PrefectClient, flow_name: str) -> FlowRun | None:
    """Return the latest completed flow run of a flow, e.g. 'process-s3-l0', None if there is none."""
    flow_runs = await client.read_flow_runs(
        flow_filter=FlowFilter(name=FlowFilterName(any_=[flow_name])),
        flow_run_filter=FlowRunFilter(
            state=FlowRunFilterState(type=FlowRunFilterStateType(any_=[StateType.COMPLETED])),
        ),
        sort=FlowRunSort.START_TIME_DESC,
        limit=1,
    )
    return flow_runs[0] if flow_runs else None


def _occurred_since(since: datetime) -> EventOccurredFilter:
    """Return the filter of the events that occurred since a time, until now."""
    return EventOccurredFilter.model_validate({"since": since, "until": datetime.now(timezone.utc)})


async def _read_events(client: PrefectClient, event_filter: EventFilter) -> list[ReceivedEvent]:
    """Read all the pages of the events of a filter."""
    page = await client.read_events(filter=event_filter, limit=EVENTS_PAGE_SIZE)
    events = list(page.events)
    while page.next_page:
        page = await client.read_events_page(str(page.next_page))
        events += page.events
    return events


class _ChainReader:
    """Read the flow runs of a chain from the Prefect API."""

    def __init__(self, client: PrefectClient):
        self.client = client
        self.flow_names: dict[UUID, str] = {}

    async def chain_run(self, flow_run: FlowRun, **kwargs) -> ChainRun:
        """Return a flow run of the chain, with the name of its flow."""
        if flow_run.flow_id not in self.flow_names:
            self.flow_names[flow_run.flow_id] = (await self.client.read_flow(flow_run.flow_id)).name
        return ChainRun(flow_run, self.flow_names[flow_run.flow_id], **kwargs)

    async def events(self, run: ChainRun) -> list[ReceivedEvent]:
        """Return the events of a flow run: its resource, or one of their related resources."""
        since = (run.flow_run.start_time or run.flow_run.created or datetime.now(timezone.utc)) - EVENTS_MARGIN
        return await _read_events(
            self.client,
            EventFilter(
                occurred=_occurred_since(since),
                any_resource=EventAnyResourceFilter(id=[f"prefect.flow-run.{run.flow_run.id}"]),
                event=EventNameFilter(exclude_prefix=IGNORED_EVENT_PREFIXES),
            ),
        )

    async def triggered_runs(self, run: ChainRun, events: list[ReceivedEvent]) -> list[ChainRun]:
        """Return the flow runs started by the automations from events of a flow run."""
        if not events:
            return []
        by_id = {f"prefect.event.{event.id}": event for event in events}
        executions = await _read_events(
            self.client,
            EventFilter(
                occurred=_occurred_since(min(event.occurred for event in events)),
                event=EventNameFilter(name=[AUTOMATION_EXECUTED_EVENT]),
                related=EventRelatedFilter(id=list(by_id), role=[TRIGGERING_EVENT_ROLE]),
            ),
        )
        # Event that started each flow run
        started: dict[UUID, ReceivedEvent] = {}
        for execution in executions:
            triggers = [r.id for r in execution.related if r.role == TRIGGERING_EVENT_ROLE and r.id in by_id]
            created = [r.id for r in execution.related if r.role == FLOW_RUN_ROLE]
            for trigger in triggers[:1]:
                for flow_run_id in created:
                    started[UUID(flow_run_id.removeprefix("prefect.flow-run."))] = by_id[trigger]
        if not started:
            return []
        flow_runs = await self.read_flow_runs(FlowRunFilter(id=FlowRunFilterId(any_=list(started))))
        return [
            await self.chain_run(
                flow_run,
                parent=run,
                trigger=started[flow_run.id].event,
                trigger_payload=dict(started[flow_run.id].payload),
            )
            for flow_run in flow_runs
        ]

    async def subflow_runs(self, run: ChainRun) -> list[ChainRun]:
        """Return the sub-flow runs of a flow run."""
        flow_runs = await self.read_flow_runs(
            FlowRunFilter(parent_flow_run_id=FlowRunFilterParentFlowRunId(any_=[run.flow_run.id])),
        )
        return [await self.chain_run(flow_run, parent=run, trigger=SUBFLOW) for flow_run in flow_runs]

    async def read_flow_runs(self, flow_run_filter: FlowRunFilter) -> list[FlowRun]:
        """Return the flow runs of a filter, sorted by start."""
        return await read_all(
            self.client.read_flow_runs,
            flow_run_filter=flow_run_filter,
            sort=FlowRunSort.START_TIME_ASC,
        )


async def flow_run_chain(client: PrefectClient, root: FlowRun, max_runs: int = 1000) -> list[ChainRun]:
    """
    Return the chain of the flow runs that follow a flow run, beginning with it: the flow runs started by the
    automations from its events, and its sub-flow runs, then those that follow them, and so on, breadth first.

    Args:
        client: Prefect client.
        root: First flow run of the chain, e.g. a Level-0 processing.
        max_runs: Maximum number of flow runs of the chain, to stop on an unexpected loop of automations.
    """
    reader = _ChainReader(client)
    root_run = await reader.chain_run(root)
    chain: list[ChainRun] = []
    seen: set[UUID] = {root.id}
    queue = deque([root_run])
    while queue and len(chain) < max_runs:
        run = queue.popleft()
        chain.append(run)
        events = await reader.events(run)
        # Products of the product events of the flow run
        run.products = [
            event.payload["product"]
            for event in events
            if event.resource.id == f"prefect.flow-run.{run.flow_run.id}"
            and isinstance(event.payload.get("product"), dict)
            and "id" in event.payload["product"]
        ]
        for child in await reader.subflow_runs(run) + await reader.triggered_runs(run, events):
            if child.flow_run.id not in seen:
                seen.add(child.flow_run.id)
                run.children.append(child)
                queue.append(child)
    if queue:
        get_logger().warning(f"⚠️ The chain is truncated to {max_runs} flow runs")
    return chain


async def add_chain_timing(timing: ScenarioTiming, chain: list[ChainRun]) -> list[ChainRun]:
    """
    Add the steps of the flow runs of a chain to the products that they generate or use, with their ADFs:
    - a flow run with product events is the processing of these products,
    - a flow run of a quicklook flow (with 'quicklook' in its name) is the quicklook generation of the items of the
      event that started it.

    Return the other flow runs, e.g. the parent flow runs of a processing, or the flow runs not finished.
    """
    others = []
    for run in chain:
        if run.products:
            step, items = Step.PROCESSING, run.products
        elif "quicklook" in run.flow_name.lower() and run.trigger_items:
            step, items = Step.QUICKLOOK, run.trigger_items
        else:
            others.append(run)
            continue
        if not run.flow_run.end_time:
            others.append(run)
        outputs = [timing.element(Category.PRODUCT, item.get("collection") or "", item["id"]) for item in items]
        await timing.add_processing_flow_run(run.flow_run, outputs, step)
    return others
