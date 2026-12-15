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
Duration of the steps of a scenario run with the deployed Prefect flows, e.g. by a notebook that stages input
products, converts them to Zarr, then processes them.

For each element of the scenario (input product, ADF, generated product), the duration of its staging, search,
conversion, processing and quicklook generation is read from the Prefect API: the latest completed flow run of each
step, found by its name, so the steps done before, e.g. by a previous run of the notebook, are included. Or given flow
runs, e.g. the flow runs triggered by a processing, found by rs_workflows.utils.flow_chain.

Use rs_workflows.utils.timing_plots to draw them as a table or a timeline.
"""

import csv
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any
from uuid import UUID

from prefect.client.orchestration import PrefectClient
from prefect.client.schemas.filters import (
    FlowRunFilter,
    FlowRunFilterName,
    FlowRunFilterState,
    FlowRunFilterStateType,
    LogFilter,
    LogFilterTaskRunId,
    TaskRunFilter,
    TaskRunFilterFlowRunId,
)
from prefect.client.schemas.objects import FlowRun, StateType, TaskRun, TaskRunResult
from prefect.client.schemas.sorting import FlowRunSort, LogSort

from rs_workflows.utils.prefect import get_logger

# Maximum number of objects read by a request to the Prefect API
PAGE_SIZE = 200

# Tasks of the processing flow runs (see rs_workflows.on_demand_processing): the processor, and the staging or search
# of each ADF, with the 'stage-aux' sub-tasks of the latter
PROCESSOR_TASK = "run-processor"
ADF_TASK = "Process input ADFS"
AUX_STAGING_TASK = "stage-aux"

# Logs of the ADF tasks: the collection of the ADF, then each of its items
ADF_COLLECTION_LOG = re.compile(r"Selected ADFS collection (\S+) for ADFS ")
ADF_ITEM_LOG = re.compile(r"Staged ADFS: <Item id=([^>]+)>")
# Log of the 'stage-aux' sub-tasks when the ADF is found in the catalog or the EarthDataHub, without staging it
SEARCH_ONLY_LOG = "skipping staging"


class Step(StrEnum):
    """Functional step of an element of a scenario."""

    STAGING = "Staging"
    # Search of an ADF already in the catalog, or read by the processor from the EarthDataHub: it is not staged
    SEARCH = "Search"
    CONVERSION = "Conversion"
    PROCESSING = "Processing"
    QUICKLOOK = "Quicklook"


class Category(StrEnum):
    """Category of an element of a scenario."""

    INPUT = "Input"
    ADF = "ADF"
    PRODUCT = "Product"


@dataclass
class Phase:
    """A step of an element of a scenario, done by a Prefect flow run."""

    step: Step
    start: datetime
    end: datetime
    flow_run: str
    # Start and end of the processor in a processing flow run (its 'run-processor' tasks)
    processor: tuple[datetime, datetime] | None = None

    @property
    def duration(self) -> timedelta:
        """Duration of the step."""
        return self.end - self.start


@dataclass
class Element:
    """An input product, ADF or generated product of a scenario, with its steps."""

    category: Category
    collection: str
    item_id: str
    phases: list[Phase] = field(default_factory=list)

    def duration(self, step: Step) -> timedelta | None:
        """Total duration of a step, done by one or more flow runs, None if the element has no such step."""
        durations = [phase.duration for phase in self.phases if phase.step == step]
        return sum(durations, timedelta()) if durations else None

    def processor_duration(self) -> timedelta | None:
        """Total duration of the processor in the processing steps, None if it is unknown."""
        durations = [end - start for phase in self.phases if phase.processor for start, end in [phase.processor]]
        return sum(durations, timedelta()) if durations else None

    @property
    def start(self) -> datetime | None:
        """Start of the first step, None without step."""
        return min((phase.start for phase in self.phases), default=None)


def format_duration(duration: timedelta | None) -> str:
    """Format a duration as H:MM:SS, an empty string without duration."""
    if duration is None:
        return ""
    minutes, seconds = divmod(round(duration.total_seconds()), 60)
    return f"{minutes // 60}:{minutes % 60:02}:{seconds:02}"


async def read_all(read: Callable[..., Awaitable[list[Any]]], **kwargs) -> list[Any]:
    """Read all the pages of a Prefect API request."""
    results: list[Any] = []
    while True:
        page = await read(**kwargs, limit=PAGE_SIZE, offset=len(results))
        results += page
        if len(page) < PAGE_SIZE:
            return results


async def latest_completed_flow_run(client: PrefectClient, name: str) -> FlowRun | None:
    """Return the latest completed flow run of a name, None if there is none, e.g. if it was deleted."""
    flow_runs = await client.read_flow_runs(
        flow_run_filter=FlowRunFilter(
            name=FlowRunFilterName(any_=[name]),
            state=FlowRunFilterState(type=FlowRunFilterStateType(any_=[StateType.COMPLETED])),
        ),
        sort=FlowRunSort.START_TIME_DESC,
        limit=1,
    )
    if not flow_runs:
        get_logger().warning(f"⚠️ No completed flow run {name!r} in Prefect: its duration is missing")
        return None
    return flow_runs[0]


class ScenarioTiming:
    """
    Steps of the elements of a scenario, read from the Prefect API.

    Example:
        async with get_client() as client:
            timing = ScenarioTiming(client)
            slc = timing.element(Category.INPUT, "s1-l1-iw-slc", slc_id)
            await timing.add_flow_run(slc, Step.STAGING, f"stage-{slc_id}")
            await timing.add_processing_run(f"s1-ard-{pipeline}-{slc_id}", [timing.element(...) for ...])
    """

    def __init__(self, client: PrefectClient):
        self.client = client
        # Elements of the scenario, by item ID
        self.elements: dict[str, Element] = {}

    def element(self, category: Category, collection: str, item_id: str) -> Element:
        """Return the element of an item, created if needed."""
        return self.elements.setdefault(item_id, Element(category, collection, item_id))

    async def add_flow_run(self, element: Element, step: Step, flow_run_name: str) -> FlowRun | None:
        """
        Add the latest completed flow run of a name to the steps of an element, e.g. the staging or conversion of an
        input product. Return it, None if there is none.
        """
        flow_run = await latest_completed_flow_run(self.client, flow_run_name)
        if flow_run and flow_run.start_time and flow_run.end_time:
            element.phases.append(Phase(step, flow_run.start_time, flow_run.end_time, flow_run.name))
        return flow_run

    async def add_processing_run(self, flow_run_name: str, outputs: list[Element]) -> FlowRun | None:
        """
        Add the latest completed flow run of a name, run by the generic processing, to the processing steps of its
        output elements, with its ADFs: see add_processing_flow_run.

        Return the flow run, None if there is none.
        """
        flow_run = await latest_completed_flow_run(self.client, flow_run_name)
        if flow_run:
            await self.add_processing_flow_run(flow_run, outputs)
        return flow_run

    async def add_processing_flow_run(self, flow_run: FlowRun, outputs: list[Element], step: Step = Step.PROCESSING):
        """
        Add a flow run, e.g. run by the generic processing (see rs_workflows.on_demand_processing), to a step of its
        output elements (processing by default), with the duration of its processor. Nothing if it is not finished.

        Its ADFs are added too, from the logs of its 'Process input ADFS' tasks: the duration of these tasks is a
        staging step, or a search step if their 'stage-aux' sub-tasks only found the ADF in the catalog or the
        EarthDataHub, without staging it.
        """
        if not flow_run.start_time or not flow_run.end_time:
            return
        task_runs: list[TaskRun] = [
            task_run
            for task_run in await read_all(
                self.client.read_task_runs,
                task_run_filter=TaskRunFilter(flow_run_id=TaskRunFilterFlowRunId(any_=[flow_run.id])),
            )
            if task_run.start_time and task_run.end_time
        ]

        processor_runs = [task_run for task_run in task_runs if task_run.name.startswith(PROCESSOR_TASK)]
        processor: tuple[datetime, datetime] | None = None
        if processor_runs:
            processor = (
                min(run.start_time for run in processor_runs if run.start_time),
                max(run.end_time for run in processor_runs if run.end_time),
            )
        for output in outputs:
            output.phases.append(Phase(step, flow_run.start_time, flow_run.end_time, flow_run.name, processor))

        await self._add_adfs(flow_run, task_runs)

    async def _add_adfs(self, flow_run: FlowRun, task_runs: list[TaskRun]):
        """Add the ADFs staged or searched by the 'Process input ADFS' tasks of a processing flow run."""
        # Start and end of each ADF task
        adf_runs: dict[UUID, tuple[datetime, datetime]] = {
            task_run.id: (task_run.start_time, task_run.end_time)
            for task_run in task_runs
            if task_run.name.startswith(ADF_TASK) and task_run.start_time and task_run.end_time
        }
        if not adf_runs:
            return
        # 'Process input ADFS' task of each 'stage-aux' sub-task
        parents: dict[UUID, UUID] = {
            task_run.id: parent.id
            for task_run in task_runs
            if task_run.name.startswith(AUX_STAGING_TASK)
            for parent in task_run.task_inputs.get("__parents__", [])
            if isinstance(parent, TaskRunResult) and parent.id in adf_runs
        }
        logs = await read_all(
            self.client.read_logs,
            log_filter=LogFilter(task_run_id=LogFilterTaskRunId(any_=[*adf_runs, *parents])),
            sort=LogSort.TIMESTAMP_ASC,
        )
        # ADF tasks that only search their ADF, without staging it
        search_only = {parents[log.task_run_id] for log in logs if SEARCH_ONLY_LOG in log.message}

        collections: dict[UUID, str] = {}
        for log in logs:
            if log.task_run_id not in adf_runs:
                continue
            if match := ADF_COLLECTION_LOG.search(log.message):
                # Collection without its owner
                collections[log.task_run_id] = match[1].split(":")[-1]
            elif match := ADF_ITEM_LOG.search(log.message):
                start, end = adf_runs[log.task_run_id]
                adf = self.element(Category.ADF, collections.get(log.task_run_id, ""), match[1])
                step = Step.SEARCH if log.task_run_id in search_only else Step.STAGING
                # An item logged twice by the same task is counted once
                if not any(phase.flow_run == flow_run.name and phase.start == start for phase in adf.phases):
                    adf.phases.append(Phase(step, start, end, flow_run.name))

    def sorted_elements(self) -> list[Element]:
        """Return the elements sorted by category (inputs, ADFs, products), then by start of their first step."""
        return sorted(
            self.elements.values(),
            key=lambda element: (
                list(Category).index(element.category),
                element.start is None,
                element.start or datetime.min,
                element.item_id,
            ),
        )

    def table(self) -> list[dict[str, str]]:
        """
        Return one row per element, sorted by sorted_elements, with its category, collection, item ID, the total
        duration of each step done by at least one element (H:MM:SS), and of the processor in its processing steps.
        """
        steps = [step for step in Step if any(phase.step == step for e in self.elements.values() for phase in e.phases)]
        return [
            {
                "Type": element.category.value,
                "Collection": element.collection,
                "Element": element.item_id,
                **{step.value: format_duration(element.duration(step)) for step in steps},
                "of which processor": format_duration(element.processor_duration()),
            }
            for element in self.sorted_elements()
        ]

    def write_csv(self, path: Path | str) -> Path:
        """Write the table in a CSV file, return its path."""
        path = Path(path)
        rows = self.table()
        with open(path, "w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]) if rows else ["Type", "Collection", "Element"])
            writer.writeheader()
            writer.writerows(rows)
        return path
