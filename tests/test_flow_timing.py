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

"""Unit tests for the duration of the steps of a scenario, read from Prefect, and their table and timeline."""

import csv
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from matplotlib.figure import Figure
from prefect.client.schemas.objects import TaskRunResult

from rs_workflows.utils import flow_timing, timing_plots
from rs_workflows.utils.flow_timing import (
    Category,
    Element,
    Phase,
    ScenarioTiming,
    Step,
    format_duration,
)

T0 = datetime(2026, 12, 14, 9, 0, tzinfo=timezone.utc)


def at(hours: float) -> datetime:
    """Return the time some hours after T0."""
    return T0 + timedelta(hours=hours)


def _flow_run(name: str, start: float, end: float):
    """Return a completed flow run."""
    return SimpleNamespace(id=uuid4(), name=name, start_time=at(start), end_time=at(end))


def _task_run(name: str, start: float | None, end: float | None, parent=None):
    """Return a task run, a sub-task of a parent task run if given."""
    return SimpleNamespace(
        id=uuid4(),
        name=f"{name}-{uuid4().hex[:3]}",
        start_time=at(start) if start is not None else None,
        end_time=at(end) if end is not None else None,
        task_inputs={"__parents__": [TaskRunResult(id=parent.id)]} if parent else {},
    )


def _log(task_run, message: str):
    """Return a log of a task run."""
    return SimpleNamespace(task_run_id=task_run.id, message=message)


def _adf_logs(task_run, collection: str, *item_ids: str) -> list:
    """Return the logs of a 'Process input ADFS' task."""
    return [
        _log(task_run, f"Selected ADFS collection copernicus:{collection} for ADFS X"),
        *[_log(task_run, f"Staged ADFS: <Item id={item_id}>") for item_id in item_ids],
    ]


def _client(flow_runs: list, task_runs: list | None = None, logs: list | None = None) -> MagicMock:
    """
    Return a mocked Prefect client that returns the flow runs of a name, then all the task runs and logs, by page.
    """
    client = MagicMock()

    async def read_flow_runs(flow_run_filter, sort, limit):
        assert (sort, limit) == (flow_timing.FlowRunSort.START_TIME_DESC, 1)
        return [run for run in flow_runs if run.name in flow_run_filter.name.any_][:1]

    def pages(objects):
        async def read(limit, offset, **_kwargs):
            end = offset + limit
            return (objects or [])[offset:end]

        return AsyncMock(side_effect=read)

    client.read_flow_runs = AsyncMock(side_effect=read_flow_runs)
    client.read_task_runs = pages(task_runs)
    client.read_logs = pages(logs)
    return client


@pytest.mark.parametrize(
    "duration, expected",
    [
        (None, ""),
        (timedelta(), "0:00:00"),
        (timedelta(seconds=59.6), "0:01:00"),
        (timedelta(hours=26, minutes=3, seconds=4), "26:03:04"),
    ],
)
def test_format_duration(duration, expected):
    """A duration is formatted as H:MM:SS."""
    assert format_duration(duration) == expected


def test_element_durations():
    """The duration of a step is the total of its flow runs, the processor duration the total of the processors."""
    element = Element(Category.INPUT, "s1-l1-iw-slc", "slc")
    assert (element.duration(Step.STAGING), element.processor_duration(), element.start) == (None, None, None)
    element.phases = [
        Phase(Step.STAGING, at(1), at(2), "stage-slc"),
        Phase(Step.STAGING, at(0), at(0.5), "stage-slc"),
        Phase(Step.PROCESSING, at(3), at(4), "process", (at(3.25), at(3.75))),
        Phase(Step.PROCESSING, at(5), at(6), "process"),
    ]
    assert element.duration(Step.STAGING) == timedelta(hours=1.5)
    assert element.duration(Step.PROCESSING) == timedelta(hours=2)
    assert element.duration(Step.CONVERSION) is None
    assert element.processor_duration() == timedelta(hours=0.5)
    assert element.start == at(0)


async def test_latest_completed_flow_run(mocker):
    """The latest completed flow run of a name is returned, None with a warning if there is none."""
    logger = mocker.patch.object(flow_timing, "get_logger", return_value=MagicMock()).return_value
    run = _flow_run("stage-slc", 0, 1)
    client = _client([run])
    assert await flow_timing.latest_completed_flow_run(client, "stage-slc") is run
    flow_run_filter = client.read_flow_runs.call_args.kwargs["flow_run_filter"]
    assert flow_run_filter.state.type.any_ == [flow_timing.StateType.COMPLETED]
    logger.warning.assert_not_called()

    assert await flow_timing.latest_completed_flow_run(client, "stage-other") is None
    logger.warning.assert_called_once()


async def test_add_flow_run(mocker):
    """The latest completed flow run of a step is added to the element, nothing if there is none."""
    mocker.patch.object(flow_timing, "get_logger", return_value=MagicMock())
    timing = ScenarioTiming(_client([_flow_run("stage-slc", 0, 1)]))
    slc = timing.element(Category.INPUT, "s1-l1-iw-slc", "slc")
    assert timing.element(Category.ADF, "other", "slc") is slc

    assert await timing.add_flow_run(slc, Step.STAGING, "stage-slc")
    assert await timing.add_flow_run(slc, Step.CONVERSION, "convert-slc") is None
    assert slc.phases == [Phase(Step.STAGING, at(0), at(1), "stage-slc")]


async def test_add_processing_run(mocker):
    """
    A processing flow run is added to its outputs, with its processor, and its ADFs, staged or searched, from the logs
    of its ADF tasks and their sub-tasks.
    """
    mocker.patch.object(flow_timing, "PAGE_SIZE", 2)  # several pages
    run = _flow_run("s1-ard-csl", 10, 12)
    orbit = _task_run("Process input ADFS", 10.1, 10.2)
    dem = _task_run("Process input ADFS", 10.1, 10.15)
    etad = _task_run("Process input ADFS", 10.1, 10.12)
    unknown = _task_run("Process input ADFS", 10.1, 10.11)  # without sub-task: staging
    task_runs = [
        orbit,
        dem,
        etad,
        unknown,
        _task_run("stage-aux", 10.1, 10.2, orbit),
        dem_search := _task_run("stage-aux", 10.1, 10.15, dem),
        etad_search := _task_run("stage-aux", 10.1, 10.12, etad),
        _task_run("stage-aux", 10.1, 10.2),  # without parent: ignored
        _task_run("Generate payload file", 10.2, 10.3),
        _task_run("run-processor", 10.5, 11),
        _task_run("run-processor", 10.25, 10.75),
        _task_run("run-processor", None, None),  # not run: ignored
    ]
    logs = [
        *_adf_logs(orbit, "s1-aux_poeorb", "orbit_1", "orbit_1", "orbit_2"),  # orbit_1 logged twice: counted once
        *_adf_logs(dem, "copernicus-dem", "GLO-30"),
        _log(dem_search, "AUX items found in earthdatahub; skipping staging."),
        *_adf_logs(etad, "s1-l1-iw-etad", "etad"),
        _log(etad_search, "AUX items found in catalog; skipping staging."),
        _log(unknown, "Staged ADFS: <Item id=other>"),
    ]
    timing = ScenarioTiming(_client([run], task_runs, logs))
    etad_element = timing.element(Category.ADF, "s1-l1-iw-etad", "etad")
    etad_element.phases.append(Phase(Step.STAGING, at(0), at(1), "stage-etad"))
    products = [timing.element(Category.PRODUCT, "s01siwcsl", product) for product in ("csl_1", "csl_2")]

    assert await timing.add_processing_run("s1-ard-csl", products) is run

    processing = Phase(Step.PROCESSING, at(10), at(12), "s1-ard-csl", (at(10.25), at(11)))
    assert [product.phases for product in products] == [[processing], [processing]]
    assert timing.elements["orbit_1"] == Element(
        Category.ADF,
        "s1-aux_poeorb",
        "orbit_1",
        [Phase(Step.STAGING, at(10.1), at(10.2), "s1-ard-csl")],
    )
    assert timing.elements["orbit_2"].phases == [Phase(Step.STAGING, at(10.1), at(10.2), "s1-ard-csl")]
    assert timing.elements["GLO-30"].collection == "copernicus-dem"
    assert timing.elements["GLO-30"].phases == [Phase(Step.SEARCH, at(10.1), at(10.15), "s1-ard-csl")]
    assert etad_element.phases[1:] == [Phase(Step.SEARCH, at(10.1), at(10.12), "s1-ard-csl")]
    assert timing.elements["other"].collection == ""
    assert timing.elements["other"].phases == [Phase(Step.STAGING, at(10.1), at(10.11), "s1-ard-csl")]


async def test_add_processing_run_missing(mocker):
    """Without completed flow run, nothing is added."""
    mocker.patch.object(flow_timing, "get_logger", return_value=MagicMock())
    client = _client([])
    timing = ScenarioTiming(client)
    product = timing.element(Category.PRODUCT, "s01siwcsl", "csl")
    assert await timing.add_processing_run("s1-ard-csl", [product]) is None
    assert not product.phases
    client.read_task_runs.assert_not_called()


async def test_add_processing_run_without_tasks():
    """Without processor nor ADF task, the processing is added without processor, and no log is read."""
    client = _client([_flow_run("s1-ard-csl", 0, 1)], [_task_run("Generate payload file", 0.1, 0.2)])
    timing = ScenarioTiming(client)
    product = timing.element(Category.PRODUCT, "s01siwcsl", "csl")
    await timing.add_processing_run("s1-ard-csl", [product])
    assert product.phases == [Phase(Step.PROCESSING, at(0), at(1), "s1-ard-csl")]
    client.read_logs.assert_not_called()


def _scenario() -> ScenarioTiming:
    """Return a scenario with inputs, ADFs and products, the second day after an idle period."""
    timing = ScenarioTiming(MagicMock())
    product = timing.element(Category.PRODUCT, "s01siwcsl", "csl")
    product.phases.append(Phase(Step.PROCESSING, at(26), at(27), "s1-ard-csl", (at(26.25), at(26.75))))
    slc = timing.element(Category.INPUT, "s1-l1-iw-slc", "slc")
    slc.phases += [Phase(Step.STAGING, at(0), at(0.5), "stage-slc"), Phase(Step.CONVERSION, at(0.5), at(1.5), "c")]
    timing.element(Category.ADF, "s1-l1-iw-etad", "etad").phases += [
        Phase(Step.STAGING, at(0.5), at(0.55), "stage-etad"),
        Phase(Step.SEARCH, at(26.1), at(26.11), "s1-ard-csl"),
    ]
    timing.element(Category.ADF, "s01_adf_refdb", "refdb")  # without flow run
    timing.element(Category.INPUT, "s1-l1-iw-slc", "first").phases.append(Phase(Step.STAGING, at(-1), at(0), "s"))
    return timing


def test_table_and_csv(tmp_path):
    """The table has one row per element, sorted by category then start, and one column per step."""
    timing = _scenario()
    assert [element.item_id for element in timing.sorted_elements()] == ["first", "slc", "etad", "refdb", "csl"]
    table = timing.table()
    assert list(table[0]) == [
        "Type",
        "Collection",
        "Element",
        "Staging",
        "Search",
        "Conversion",
        "Processing",
        "of which processor",
    ]
    assert table[1] == {
        "Type": "Input",
        "Collection": "s1-l1-iw-slc",
        "Element": "slc",
        "Staging": "0:30:00",
        "Search": "",
        "Conversion": "1:00:00",
        "Processing": "",
        "of which processor": "",
    }
    assert (table[2]["Staging"], table[2]["Search"]) == ("0:03:00", "0:00:36")
    assert (table[4]["Processing"], table[4]["of which processor"]) == ("1:00:00", "0:30:00")

    path = timing.write_csv(tmp_path / "table.csv")
    with open(path, encoding="utf-8", newline="") as file:
        assert list(csv.DictReader(file)) == table

    empty = ScenarioTiming(MagicMock()).write_csv(tmp_path / "empty.csv")
    assert empty.read_text(encoding="utf-8").strip() == "Type,Collection,Element"


def test_active_periods():
    """The steps separated by less than the maximum idle duration are in the same active period."""
    phases = [
        Phase(Step.STAGING, at(0), at(1), "a"),
        Phase(Step.STAGING, at(1.5), at(2), "b"),
        Phase(Step.STAGING, at(0.5), at(0.75), "c"),  # within the first period
        Phase(Step.STAGING, at(5), at(6), "d"),
    ]
    assert timing_plots.active_periods(phases, timedelta(hours=1)) == [(at(0), at(2)), (at(5), at(6))]
    assert timing_plots.active_periods(phases, timedelta(hours=3)) == [(at(0), at(6))]
    assert not timing_plots.active_periods([], timedelta(hours=1))


def test_time_axis():
    """The idle periods are cut from the time axis, its ticks have the date at the start of each period."""
    axis = timing_plots._TimeAxis([(at(0), at(1.5)), (at(26), at(27))])  # pylint: disable=protected-access
    cut = 2.5 * 0.04
    assert (axis.active, axis.cut_width, axis.width) == (timedelta(hours=2.5), pytest.approx(cut), 2.5 + cut)
    assert (axis.x(at(0)), axis.x(at(1)), axis.x(at(26.5))) == (0, 1, pytest.approx(2 + cut))
    ticks, labels = axis.ticks()
    # 2.5 hours of activity: a tick every 15 minutes
    assert labels[:2] == ["2026-12-14\n09:00", "09:15"]
    assert labels[6] == "10:30"
    assert labels[7:9] == ["2026-12-15\n11:00", "11:15"]
    assert ticks[7] == pytest.approx(1.5 + cut)


def test_time_axis_short_period():
    """An active period without tick at a multiple of the tick step has a tick at its start, with its date."""
    axis = timing_plots._TimeAxis(  # pylint: disable=protected-access
        [(at(0), at(10)), (at(30.1), at(30.15))],
    )
    _ticks, labels = axis.ticks()
    assert labels[-1] == "2026-12-15\n15:06"


def _legend(figure: Figure) -> list[str]:
    """Return the labels of the legend of a figure."""
    legend = figure.get_axes()[0].get_legend()
    assert legend
    return [text.get_text() for text in legend.get_texts()]


def test_figures(tmp_path):
    """The table and the timeline are drawn and saved as images."""
    timing = _scenario()
    table = timing_plots.table_figure(timing, "Table")
    timeline = timing_plots.timeline_figure(timing, "Timeline")
    assert isinstance(table, Figure) and isinstance(timeline, Figure)
    texts = [text.get_text() for text in timeline.get_axes()[0].texts]
    assert "24:30:00 idle" in texts and "1:00:00" in texts
    assert _legend(timeline) == [
        "Staging",
        "Conversion",
        "Search (ADF already in the catalog or in the EarthDataHub)",
        "Processing (flow run)",
        "Processor",
    ]
    for figure, name in ((table, "table.png"), (timeline, "timeline.png")):
        path = timing_plots.save_figure(figure, tmp_path / name)
        assert path.read_bytes().startswith(b"\x89PNG")


def test_figures_without_steps():
    """Without element or step, no figure can be drawn."""
    timing = ScenarioTiming(MagicMock())
    with pytest.raises(ValueError, match="no table"):
        timing_plots.table_figure(timing, "Table")
    timing.element(Category.ADF, "s01_adf_refdb", "refdb")
    with pytest.raises(ValueError, match="no timeline"):
        timing_plots.timeline_figure(timing, "Timeline")


async def test_add_processing_flow_run():
    """A flow run is added to a step of its outputs, nothing if it is not finished."""
    client = _client([], [_task_run("run-processor", 0.1, 0.2)])
    timing = ScenarioTiming(client)
    product = timing.element(Category.PRODUCT, "s03olcefr", "efr")
    await timing.add_processing_flow_run(_flow_run("ql", 0, 1), [product], Step.QUICKLOOK)
    assert product.phases == [Phase(Step.QUICKLOOK, at(0), at(1), "ql", (at(0.1), at(0.2)))]

    running = _flow_run("ql", 2, 3)
    running.end_time = None
    await timing.add_processing_flow_run(running, [product])
    assert len(product.phases) == 1
    client.read_task_runs.assert_called_once()


def test_table_present_steps():
    """The table only has the steps done by at least one element, the timeline legend has the quicklooks."""
    timing = ScenarioTiming(MagicMock())
    product = timing.element(Category.PRODUCT, "s03olcefr", "efr")
    product.phases += [Phase(Step.PROCESSING, at(0), at(1), "l1"), Phase(Step.QUICKLOOK, at(1), at(1.1), "ql")]
    assert list(timing.table()[0]) == ["Type", "Collection", "Element", "Processing", "Quicklook", "of which processor"]
    assert _legend(timing_plots.timeline_figure(timing, "Timeline")) == [
        "Processing (flow run)",
        "Processor",
        "Quicklook",
    ]
