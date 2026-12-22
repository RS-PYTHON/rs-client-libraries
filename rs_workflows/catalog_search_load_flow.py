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

"""Concurrent catalog searches for reproducing catalog timeouts."""

import asyncio
import math
import random
from time import perf_counter
from typing import Any, NotRequired, TypedDict

import aiohttp
from prefect import flow

from rs_workflows.flow_utils import FlowEnv, FlowEnvArgs
from rs_workflows.utils.prefect import get_logger


class SearchResult(TypedDict):
    """Outcome of one HTTP search, without retaining its response body."""

    request_id: int
    status: int | None
    elapsed_seconds: float
    error: str | None
    collection: NotRequired[str]


@flow(name="load-test-catalog-search", retries=0)
async def catalog_search_load(
    env: FlowEnvArgs,
    catalog_cql2: dict[str, Any],
    collections: list[str],
    request_count: int = 1000,
    timeout_seconds: float = 30,
    random_collection_per_request: bool = False,
) -> list[SearchResult]:
    """
    Send a burst of concurrent POST catalog searches. Run only on an approved test environment.

    Use the same filter, sortby and limit fields as search-catalog. The limit defaults to one item per
    response; pagination and retries are disabled so each attempt sends exactly one search request.
    All attempts finish before a failure is raised. Per-request timings and errors are logged.
    If random_collection_per_request is enabled, each request searches one randomly chosen collection,
    with replacement, and its result includes the selected collection.
    """
    if isinstance(request_count, bool) or not isinstance(request_count, int) or request_count < 1:
        raise ValueError("request_count must be a positive integer")
    if not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be finite and positive")
    if random_collection_per_request and not collections:
        raise ValueError("collections must not be empty when choosing a random collection per request")

    logger = get_logger()
    flow_env = FlowEnv(env)
    catalog_client = flow_env.rs_client.get_catalog_client()
    body = {
        **catalog_cql2,
        "limit": catalog_cql2.get("limit", 1),
        "collections": [catalog_client.full_collection_id(None, collection, "_") for collection in collections],
    }
    if "filter" in body:
        body.setdefault("filter-lang", "cql2-json")
    cookies = {"session": catalog_client.rs_server_oauth2_cookie} if catalog_client.rs_server_oauth2_cookie else {}
    headers = catalog_client.apikey_headers.get("headers", {})
    url = f"{catalog_client.stac_href.rstrip('/')}/search"

    async def search(session: aiohttp.ClientSession, request_id: int) -> SearchResult:
        started = perf_counter()
        status = None
        error = None
        selected_collection = random.choice(body["collections"]) if random_collection_per_request else None
        request_body = {**body, "collections": [selected_collection]} if selected_collection is not None else body
        try:
            async with session.post(url, json=request_body, allow_redirects=False) as response:
                status = response.status
                response.raise_for_status()
                if status != 200:
                    raise ValueError(f"Expected HTTP 200, received {status}")
                content = await response.json()
                if not isinstance(content, dict) or content.get("type") != "FeatureCollection":
                    raise ValueError("Search response is not a STAC FeatureCollection")
                if not isinstance(content.get("features"), list):
                    raise ValueError("Search response has no features array")
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            error = f"{type(exc).__name__}: {exc}"
        result: SearchResult = {
            "request_id": request_id,
            "status": status,
            "elapsed_seconds": perf_counter() - started,
            "error": error,
        }
        if selected_collection is not None:
            result["collection"] = selected_collection
        if error is not None:
            logger.error("Catalog search result: %s", result)
        else:
            logger.info("Catalog search result: %s", result)
        return result

    with flow_env.start_span(__name__, "load-test-catalog-search"):
        logger.warning("Sending %s concurrent searches to %s; timeout=%ss", request_count, url, timeout_seconds)
        started = perf_counter()
        # aiohttp otherwise limits the burst to 100 connections.
        async with aiohttp.ClientSession(
            headers=headers,
            cookies=cookies,
            connector=aiohttp.TCPConnector(limit=request_count),
            timeout=aiohttp.ClientTimeout(total=None, connect=timeout_seconds, sock_read=timeout_seconds),
            trust_env=True,
        ) as session:
            results = await asyncio.gather(*(search(session, index) for index in range(request_count)))
        failed = sum(result["error"] is not None for result in results)
        logger.info(
            "Catalog search load finished: attempted=%s, succeeded=%s, failed=%s, elapsed_seconds=%.3f",
            request_count,
            request_count - failed,
            failed,
            perf_counter() - started,
        )
        if failed:
            raise RuntimeError(f"{failed}/{request_count} catalog searches failed; see per-request logs")
        return results
