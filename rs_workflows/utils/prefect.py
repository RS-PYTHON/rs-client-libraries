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

"""Utilities for working with Prefect (run logger and variables)."""

import inspect
import logging
from collections.abc import Awaitable
from typing import Any, cast

from prefect import get_run_logger
from prefect.exceptions import MissingContextError
from prefect.variables import Variable


def get_logger(name: str | None = None) -> logging.Logger | logging.LoggerAdapter:
    """
    Return the Prefect run logger when called from a Prefect flow or task run,
    otherwise a standard logger (e.g. when the workflow code is used outside of Prefect).

    Args:
        name: name of the standard logger. Default: module name of the caller.
    """
    try:
        return get_run_logger()
    except MissingContextError:
        if name is None:
            frame = inspect.currentframe()
            name = frame.f_back.f_globals.get("__name__", "rspy") if frame and frame.f_back else "rspy"
        return logging.getLogger(name)


def _deep_merge(value: dict[str, Any], updates: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge dictionary updates without mutating the inputs."""
    merged = value.copy()
    for key, update in updates.items():
        current = merged.get(key)
        merged[key] = _deep_merge(current, update) if isinstance(current, dict) and isinstance(update, dict) else update
    return merged


def _contains_updates(value: dict[str, Any], updates: dict[str, Any]) -> bool:
    """Return whether all nested updates are present in a dictionary."""
    for key, expected in updates.items():
        actual = value.get(key)
        if isinstance(expected, dict):
            if not isinstance(actual, dict) or not _contains_updates(actual, expected):
                return False
        elif actual != expected:
            return False
    return True


async def update_prefect_variable(variable_name: str, updates: dict[str, Any]) -> dict[str, Any]:
    """Merge updates into a Prefect variable and verify that they were persisted."""
    logger = get_logger()
    logger.info("Reading current Prefect variable %s", variable_name)

    raw_value = await cast(Awaitable[Any], Variable.get(variable_name, default={}))
    logger.info(
        "Read Prefect variable %s: type=%s, keys=%s",
        variable_name,
        type(raw_value).__name__,
        sorted(raw_value) if isinstance(raw_value, dict) else [],
    )

    value = _deep_merge(raw_value if isinstance(raw_value, dict) else {}, updates)
    logger.info("Updating Prefect variable %s with keys=%s", variable_name, sorted(updates))
    await cast(Awaitable[Any], Variable.set(variable_name, value, overwrite=True))

    saved_value = await cast(Awaitable[Any], Variable.get(variable_name, default={}))
    if not isinstance(saved_value, dict):
        raise RuntimeError(
            f"Prefect variable {variable_name!r} was not updated: expected a dictionary, "
            f"got {type(saved_value).__name__}",
        )

    if not _contains_updates(saved_value, updates):
        raise RuntimeError(f"Prefect variable {variable_name!r} was not updated: expected nested updates {updates!r}")

    logger.info("Verified Prefect variable %s update for keys=%s", variable_name, sorted(updates))
    return saved_value


async def get_or_create_prefect_variable(
    variable_name: str,
    default: Any,
    tags: list[str] | None = None,
) -> Any:
    """
    Return the value of a Prefect variable, after creating it with a default value if it doesn't exist.
    An existing variable is never modified.

    Args:
        variable_name: Name of the Prefect variable.
        default: Value of the variable if it doesn't exist.
        tags: Tags of the variable if it doesn't exist.
    """
    value = await cast(Awaitable[Any], Variable.get(variable_name))
    if value is not None:
        return value
    get_logger().info("Create the Prefect variable %s", variable_name)
    await cast(Awaitable[Any], Variable.set(variable_name, default, tags=tags))
    return default
