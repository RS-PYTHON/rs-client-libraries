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

"""Unit tests for the STAC utilities of rs_workflows."""

from datetime import datetime, timezone

import pytest
from pystac import Item

from rs_workflows.utils.stac import group_items_by_track, item_track


def _item(item_id: str, relative_orbit: int | None, orbit_state: str, start: str | None = None) -> Item:
    """Return a SAR item."""
    properties = {"sar:instrument_mode": "IW", "sat:relative_orbit": relative_orbit, "sat:orbit_state": orbit_state}
    if start:
        properties["start_datetime"] = start
        properties["end_datetime"] = start
    return Item(
        id=item_id,
        geometry=None,
        bbox=None,
        datetime=None if start else datetime(2026, 1, 1, tzinfo=timezone.utc),
        properties=properties,
    )


def test_item_track():
    """The track is read from the SAR and SAT STAC properties."""
    assert item_track(_item("slc", 117, "ascending")) == ("IW", 117, "ascending")

    with pytest.raises(ValueError, match=r"No track for the item 'slc': missing \['sat:relative_orbit'\]"):
        item_track(_item("slc", None, "ascending"))


def test_group_items_by_track():
    """The items are grouped by track, and sorted by acquisition start time in each track."""
    items = [
        _item("asc_2", 117, "ascending", "2026-04-08T17:46:32.123456Z"),
        _item("desc_1", 22, "descending", "2026-04-20T05:59:50Z"),
        _item("asc_1", 117, "ascending", "2026-03-27T17:46:32Z"),
        # No start_datetime: sorted by its datetime
        _item("asc_0", 117, "ascending"),
    ]
    tracks = group_items_by_track(items)
    assert {track: [item.id for item in track_items] for track, track_items in tracks.items()} == {
        ("IW", 117, "ascending"): ["asc_0", "asc_1", "asc_2"],
        ("IW", 22, "descending"): ["desc_1"],
    }
