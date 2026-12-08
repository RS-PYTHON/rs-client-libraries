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

"""STAC utilities"""

import json
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import Any

from pystac import Item, ItemCollection
from pystac.utils import str_to_datetime

from rs_client.stac.stac_base import StacBase
from rs_workflows.flow_utils import FlowEnv, FlowEnvArgs
from rs_workflows.utils.prefect import get_logger

# Selects the STAC client to use and any source-specific search arguments.
StacClientSelector = Callable[[FlowEnv], tuple[StacBase, dict[str, Any]]]

# Properties of a SAR acquisition that define its track: instrument mode, relative orbit and orbit direction.
# The acquisitions of the same track see the same ground from the same geometry, e.g. for the interferometric or
# multi-temporal processings (co-registration on a master acquisition).
TRACK_PROPERTIES = ("sar:instrument_mode", "sat:relative_orbit", "sat:orbit_state")


def item_track(item: Item) -> tuple:
    """
    Return the track of the SAR acquisition of an item: (instrument mode, relative orbit, orbit direction),
    from its STAC properties.

    Raises:
        ValueError: If a property of the track is missing.
    """
    track = tuple(item.properties.get(key) for key in TRACK_PROPERTIES)
    if None in track:
        missing = [key for key, value in zip(TRACK_PROPERTIES, track) if value is None]
        raise ValueError(f"No track for the item {item.id!r}: missing {missing} properties")
    return track


def group_items_by_track(items: Iterable[Item]) -> dict[tuple, list[Item]]:
    """
    Group the items of SAR acquisitions by track (see item_track), each group sorted by acquisition start time:
    the first item of a track is its oldest acquisition, e.g. its master acquisition.
    """
    tracks: dict[tuple, list[Item]] = {}
    for item in items:
        tracks.setdefault(item_track(item), []).append(item)
    for track_items in tracks.values():
        track_items.sort(key=_start_datetime)
    return tracks


def _start_datetime(item: Item) -> datetime:
    """Return the acquisition start time of an item, to sort items."""
    if start := item.properties.get("start_datetime"):
        return str_to_datetime(start)
    return item.datetime or datetime.min.replace(tzinfo=timezone.utc)


async def search(
    env: FlowEnvArgs,
    cql2: dict,
    span_name: str,
    stac_client_selector: StacClientSelector,
    error_if_empty: bool = False,
    start_log_message: str | None = None,
) -> ItemCollection | None:
    """
    Search items in a STAC catalogue.

    Args:
        env: Prefect flow environment (at least the owner_id is required)
        cql2: CQL2 filter read from the processor tasktable.
        span_name: Name of the OpenTelemetry span.
        stac_client_selector: Function receiving the flow environment and returning the STAC client
            plus source-specific search keyword arguments.
        error_if_empty: Raise a ValueError if the results are empty.
        start_log_message: Optional search start log message.
    """
    logger = get_logger()

    # Init flow environment and opentelemetry span
    flow_env = FlowEnv(env)
    with flow_env.start_span(__name__, span_name):

        logger.info(start_log_message or f"Start STAC search using CQL2: {cql2}")
        stac_client, search_kwargs = stac_client_selector(flow_env)
        found = stac_client.search(
            method="POST",
            stac_filter=cql2.get("filter"),
            max_items=cql2.get("limit"),
            collections=cql2.get("collections"),
            sortby=cql2.get("sortby"),
            timestamp=cql2.get("timestamp"),
            **search_kwargs,
        )
        if (not found) and error_if_empty:
            raise ValueError(
                f"No item found for CQL2: {json.dumps(cql2, indent=2)}",
            )
        logger.info(f"STAC search found {len(found)} result(s): {found.to_dict()}")
        return found
