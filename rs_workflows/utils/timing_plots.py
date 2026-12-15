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
Draw the duration of the steps of a scenario, read by rs_workflows.utils.flow_timing, as a table or a timeline, e.g.
to show them in a notebook and save them as images.

Requires matplotlib, installed in the Jupyter image but not a dependency of rs-client-libraries: the flows don't use
this module.
"""

from bisect import bisect_right
from datetime import datetime, timedelta
from pathlib import Path

from matplotlib.figure import Figure
from matplotlib.patches import Patch

from rs_workflows.utils.flow_timing import (
    Category,
    Element,
    Phase,
    ScenarioTiming,
    Step,
    format_duration,
)

# Colors of the steps (categorical palette, in a fixed order), and of the text and grid
STEP_COLORS = {
    Step.STAGING: "#257de0",
    Step.CONVERSION: "#f47230",
    Step.PROCESSING: "#00b894",
    Step.SEARCH: "#f2a600",
    Step.QUICKLOOK: "#ee7fac",
}
# Opacity of a processing flow run around its processor, as an hexadecimal suffix of the color
FLOW_RUN_ALPHA = "59"
TEXT_COLOR, SECONDARY_TEXT_COLOR, GRID_COLOR = "#191919", "#666666", "#e5e5e5"
HEADER_COLOR, ADF_ROW_COLOR = "#f2f2f2", "#f7f7f7"

# Candidate durations between two ticks of the time axis of the timeline
TICK_STEPS = [timedelta(minutes=minutes) for minutes in (1, 2, 5, 10, 15, 30, 60, 120, 240, 360, 720, 1440)]
# Maximum number of ticks of the time axis
MAX_TICKS = 12


def table_figure(timing: ScenarioTiming, title: str) -> Figure:
    """Return the table of the duration of each step of each element: one row per element, one column per step."""
    rows = timing.table()
    if not rows:
        raise ValueError("No element in the scenario: no table")
    columns = list(rows[0])

    figure = Figure(figsize=(16, 0.3 * (len(rows) + 2)))
    ax = figure.add_subplot()
    ax.axis("off")
    table = ax.table(
        cellText=[list(row.values()) for row in rows],
        colLabels=columns,
        cellLoc="left",
        colLoc="left",
        loc="upper left",
    )
    table.auto_set_font_size(False)
    table.set_fontsize(9)
    table.auto_set_column_width(range(len(columns)))
    for (row, column), cell in table.get_celld().items():
        cell.set_edgecolor(GRID_COLOR)
        cell.set_height(1 / (len(rows) + 2))
        # Padding of the text, relative to the width of the column: the item IDs are long
        cell.PAD = 0.01 if columns[column] == "Element" else 0.05
        if row == 0:
            # Header of each step in the color of the step, as in the timeline
            color = STEP_COLORS.get(Step(columns[column])) if columns[column] in list(Step) else None
            cell.set_text_props(weight="bold", color=TEXT_COLOR)
            cell.set_facecolor(color + "40" if color else HEADER_COLOR)
        elif rows[row - 1]["Type"] == Category.ADF:
            # ADFs on a gray background, between the inputs and the products
            cell.set_facecolor(ADF_ROW_COLOR)
    ax.set_title(title, loc="left", color=TEXT_COLOR, fontsize=11)
    return figure


def active_periods(phases: list[Phase], max_idle: timedelta) -> list[tuple[datetime, datetime]]:
    """Return the active periods of the steps: the steps separated by less than max_idle, sorted."""
    periods: list[tuple[datetime, datetime]] = []
    for start, end in sorted((phase.start, phase.end) for phase in phases):
        if periods and start - periods[-1][1] <= max_idle:
            periods[-1] = (periods[-1][0], max(periods[-1][1], end))
        else:
            periods.append((start, end))
    return periods


class _TimeAxis:  # pylint: disable=too-few-public-methods
    """Time axis of the timeline, in hours, without the idle periods, each one replaced by a short cut."""

    def __init__(self, periods: list[tuple[datetime, datetime]]):
        self.periods = periods
        self.active = sum((end - start for start, end in periods), timedelta())
        # Width of a cut, and position of each active period
        self.cut_width = self.active.total_seconds() / 3600 * 0.04
        self.starts: list[float] = []
        position = 0.0
        for start, end in periods:
            self.starts.append(position)
            position += (end - start).total_seconds() / 3600 + self.cut_width
        self.width = position - self.cut_width

    def x(self, time: datetime) -> float:
        """Position of a time of an active period."""
        i = max(bisect_right([start for start, _ in self.periods], time) - 1, 0)
        return self.starts[i] + (time - self.periods[i][0]).total_seconds() / 3600

    def ticks(self) -> tuple[list[float], list[str]]:
        """Ticks every few minutes or hours in each active period, with their date at the start of each period."""
        tick_step = next((step for step in TICK_STEPS if self.active / step <= MAX_TICKS), TICK_STEPS[-1])
        ticks, labels = [], []
        for start, end in self.periods:
            day = datetime.combine(start.date(), datetime.min.time(), start.tzinfo)
            first, last = -(-(start - day) // tick_step), (end - day) // tick_step
            times = [day + i * tick_step for i in range(first, last + 1)] or [start]
            for i, time in enumerate(times):
                ticks.append(self.x(time))
                same_day = i and time.date() == times[i - 1].date()
                labels.append(f"{time:%H:%M}" if same_day else f"{time:%Y-%m-%d}\n{time:%H:%M}")
        return ticks, labels


def timeline_figure(timing: ScenarioTiming, title: str, max_idle: timedelta = timedelta(hours=1)) -> Figure:
    """
    Return the timeline of the steps of each element, one row per element, in UTC.

    The idle periods longer than max_idle, e.g. between two runs of a notebook, are cut, with their duration. The
    duration of the long steps is written on them, the short steps are drawn with a minimum width.
    """
    elements = timing.sorted_elements()
    phases = [phase for element in elements for phase in element.phases]
    if not phases:
        raise ValueError("No step found in Prefect for the elements of the scenario: no timeline")
    axis = _TimeAxis(active_periods(phases, max_idle))

    figure = Figure(figsize=(16, 0.32 * len(elements) + 1.8))
    ax = figure.add_subplot()
    for y, element in enumerate(elements):
        for phase in element.phases:
            _draw_phase(ax, axis, y, phase)

    _draw_elements(ax, elements)

    ticks, labels = axis.ticks()
    ax.set_xticks(ticks, labels, fontsize=7, color=SECONDARY_TEXT_COLOR)
    ax.set_xlim(-axis.width * 0.01, axis.width * 1.01)
    ax.grid(axis="x", color=GRID_COLOR, linewidth=0.6)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)

    # Cut idle periods, with their duration
    for i in range(1, len(axis.periods)):
        x = axis.starts[i] - axis.cut_width / 2
        ax.axvline(x, color=SECONDARY_TEXT_COLOR, linestyle=(0, (2, 2)), linewidth=0.8)
        idle = axis.periods[i][0] - axis.periods[i - 1][1]
        ax.text(
            x,
            -0.6,
            f"{format_duration(idle)} idle",
            ha="center",
            va="bottom",
            fontsize=7,
            color=SECONDARY_TEXT_COLOR,
        )

    steps = {phase.step for phase in phases}
    ax.legend(
        handles=[
            *[
                Patch(color=STEP_COLORS[step], label=step.value)
                for step in (Step.STAGING, Step.CONVERSION)
                if step in steps
            ],
            *(
                [
                    Patch(
                        color=STEP_COLORS[Step.SEARCH],
                        label="Search (ADF already in the catalog or in the EarthDataHub)",
                    ),
                ]
                if Step.SEARCH in steps
                else []
            ),
            *(
                [
                    Patch(color=STEP_COLORS[Step.PROCESSING] + FLOW_RUN_ALPHA, label="Processing (flow run)"),
                    Patch(color=STEP_COLORS[Step.PROCESSING], label="Processor"),
                ]
                if Step.PROCESSING in steps
                else []
            ),
            *(
                [Patch(color=STEP_COLORS[Step.QUICKLOOK], label=Step.QUICKLOOK.value)]
                if Step.QUICKLOOK in steps
                else []
            ),
        ],
        loc="lower left",
        bbox_to_anchor=(0, 1.01),
        ncol=6,
        frameon=False,
        fontsize=9,
    )
    start, end = axis.periods[0][0], axis.periods[-1][1]
    ax.set_title(
        f"{title}: {format_duration(axis.active)} of activity from {start:%Y-%m-%d %H:%M} to {end:%Y-%m-%d %H:%M} UTC",
        loc="left",
        color=TEXT_COLOR,
        fontsize=11,
        pad=36,
    )
    return figure


def _draw_phase(ax, axis: _TimeAxis, y: int, phase: Phase):
    """Draw a step of an element, with a minimum width, and its duration if it is long."""
    min_width = axis.width * 0.002
    left, color = axis.x(phase.start), STEP_COLORS[phase.step]
    width = max(axis.x(phase.end) - left, min_width)
    if phase.processor:
        # Processing flow run in a light color, its processor in the color of the step
        ax.barh(y, width, left=left, height=0.7, color=color + FLOW_RUN_ALPHA)
        processor_left = axis.x(phase.processor[0])
        processor_width = max(axis.x(phase.processor[1]) - processor_left, min_width)
        ax.barh(y, processor_width, left=processor_left, height=0.7, color=color)
    else:
        ax.barh(y, width, left=left, height=0.7, color=color)
    if width > axis.width * 0.05:
        ax.text(
            left + width / 2,
            y,
            format_duration(phase.duration),
            ha="center",
            va="center",
            fontsize=7,
            color=TEXT_COLOR,
        )


def _draw_elements(ax, elements: list[Element]):
    """Label the rows with the item IDs, from top to bottom, separated and labeled by category."""
    ax.set_yticks(range(len(elements)), [element.item_id for element in elements], fontsize=7, color=TEXT_COLOR)
    ax.set_ylim(len(elements) - 0.5, -0.5)
    for y in range(1, len(elements)):
        if elements[y].category != elements[y - 1].category:
            ax.axhline(y - 0.5, color=SECONDARY_TEXT_COLOR, linewidth=0.8)
    for category in Category:
        if rows := [y for y, element in enumerate(elements) if element.category == category]:
            ax.text(
                1.005,
                (rows[0] + rows[-1]) / 2,
                f"{category.value}s",
                transform=ax.get_yaxis_transform(),
                rotation=-90,
                ha="left",
                va="center",
                fontsize=9,
                weight="bold",
                color=SECONDARY_TEXT_COLOR,
            )


def save_figure(figure: Figure, path: Path | str) -> Path:
    """Save a figure as an image (PNG, SVG... from the extension of its path) on a white background, return its path."""
    path = Path(path)
    figure.savefig(path, dpi=200, bbox_inches="tight", facecolor="white")
    return path
