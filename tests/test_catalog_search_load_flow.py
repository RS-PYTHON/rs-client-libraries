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

"""Tests for the catalog search burst, without contacting a cluster."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import MagicMock, call

import pytest
from aiohttp import web

from rs_workflows import catalog_search_load_flow as load
from rs_workflows.flow_utils import FlowEnvArgs


@pytest.fixture(name="catalog")
def catalog_fixture(mocker):
    """Replace Prefect environment loading with a catalog client."""
    client = MagicMock()
    client.stac_href = "https://catalog.example/catalog/"
    client.apikey_headers = {"headers": {"x-api-key": "test-key"}}
    client.rs_server_oauth2_cookie = "test-cookie"
    client.full_collection_id.side_effect = lambda owner, collection, separator: f"owner_{collection}"
    mocker.patch.object(load, "FlowEnv").return_value.rs_client.get_catalog_client.return_value = client
    mocker.patch.object(load, "get_logger")
    return client


async def test_default_burst_is_1000_concurrent_requests(catalog, mocker):
    """All 1000 requests must start before any response is released."""
    started = 0
    all_started = asyncio.Event()
    response = MagicMock()
    response.status = 200
    response.json = mocker.AsyncMock(return_value={"type": "FeatureCollection", "features": []})

    @asynccontextmanager
    async def post(*_args, **_kwargs):
        nonlocal started
        started += 1
        if started == 1000:
            all_started.set()
        await asyncio.wait_for(all_started.wait(), timeout=5)
        yield response

    session = mocker.patch.object(load.aiohttp, "ClientSession")
    session.return_value.__aenter__.return_value.post = MagicMock(side_effect=post)
    results = await load.catalog_search_load.fn(
        FlowEnvArgs(owner_id="owner"),
        {"filter": {"op": "=", "args": [{"property": "platform"}, "sentinel-3a"]}},
        ["products", "other_products"],
    )
    assert len(results) == started == 1000
    assert all(result["status"] == 200 and result["error"] is None for result in results)
    assert all("collection" not in result for result in results)
    assert session.call_args.kwargs["connector"].limit == 1000
    assert session.call_args.kwargs["cookies"] == {"session": "test-cookie"}
    assert session.call_args.kwargs["headers"] == {"x-api-key": "test-key"}
    assert session.call_args.kwargs["timeout"].sock_read == 30
    http_call = session.return_value.__aenter__.return_value.post.call_args
    assert http_call.args == ("https://catalog.example/catalog/search",)
    assert http_call.kwargs["json"]["collections"] == ["owner_products", "owner_other_products"]
    assert http_call.kwargs["json"]["limit"] == 1
    assert http_call.kwargs["json"]["filter-lang"] == "cql2-json"
    assert http_call.kwargs["allow_redirects"] is False
    assert catalog.full_collection_id.call_args_list == [
        call(None, "products", "_"),
        call(None, "other_products", "_"),
    ]
    await session.call_args.kwargs["connector"].close()


async def test_random_collection_is_selected_per_request(catalog, mocker):
    """Each concurrent request searches and reports exactly one selected collection."""
    selections = iter([0, 2, 1, 0])
    choice = mocker.patch.object(load.random, "choice", side_effect=lambda values: values[next(selections)])
    received = []
    all_started = asyncio.Event()
    response = MagicMock()
    response.status = 200
    response.json = mocker.AsyncMock(return_value={"type": "FeatureCollection", "features": []})

    @asynccontextmanager
    async def post(*_args, **kwargs):
        received.append(kwargs["json"])
        if len(received) == 4:
            all_started.set()
        await asyncio.wait_for(all_started.wait(), timeout=5)
        yield response

    session = mocker.patch.object(load.aiohttp, "ClientSession")
    session.return_value.__aenter__.return_value.post = MagicMock(side_effect=post)
    results = await load.catalog_search_load.fn(
        FlowEnvArgs(owner_id="owner"),
        {"filter": {"op": "=", "args": [{"property": "platform"}, "sentinel-3a"]}},
        ["TMP_COLL_1", "TMP_COLL_2", "TMP_COLL_5100"],
        request_count=4,
        random_collection_per_request=True,
    )

    expected = ["owner_TMP_COLL_1", "owner_TMP_COLL_5100", "owner_TMP_COLL_2", "owner_TMP_COLL_1"]
    assert [body["collections"] for body in received] == [[collection] for collection in expected]
    assert [result["collection"] for result in results] == expected
    assert all(body["filter-lang"] == "cql2-json" and body["limit"] == 1 for body in received)
    assert all(result["status"] == 200 and result["error"] is None for result in results)
    assert choice.call_count == 4
    await session.call_args.kwargs["connector"].close()


async def test_random_collection_requires_candidates(catalog):
    """Fail before sending requests when random selection has no candidates."""
    with pytest.raises(ValueError, match="collections must not be empty"):
        await load.catalog_search_load.fn(
            FlowEnvArgs(owner_id="owner"),
            {},
            [],
            random_collection_per_request=True,
        )


@pytest.mark.parametrize("failure", [None, "http", "timeout", "invalid"])
async def test_real_http_failures_do_not_stop_remaining_requests(catalog, failure):
    """Exercise parallel HTTP, timeout/error handling and no pagination/retries."""
    request_count = 1000 if failure is None else 8
    received = 0
    all_received = asyncio.Event()

    async def handle(request):
        nonlocal received
        received += 1
        index = received
        assert request.headers["x-api-key"] == "test-key"
        assert (await request.json())["limit"] == 1
        if received == request_count:
            all_received.set()
        await asyncio.wait_for(all_received.wait(), timeout=10)
        if index == 1:
            if failure == "http":
                return web.Response(status=503)
            if failure == "timeout":
                await asyncio.sleep(0.2)
            if failure == "invalid":
                return web.json_response({"unexpected": "body"})
        return web.json_response(
            {"type": "FeatureCollection", "features": [], "links": [{"rel": "next", "href": str(request.url)}]},
        )

    app = web.Application()
    app.router.add_post("/catalog/search", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = runner.addresses[0][1]
        catalog.stac_href = f"http://127.0.0.1:{port}/catalog/"
        if failure is None:
            results = await load.catalog_search_load.fn(
                FlowEnvArgs(owner_id="owner"),
                {},
                ["products"],
                timeout_seconds=15,
            )
            assert len(results) == 1000
        else:
            with pytest.raises(RuntimeError, match="1/8 catalog searches failed"):
                await load.catalog_search_load.fn(
                    FlowEnvArgs(owner_id="owner"),
                    {},
                    ["products"],
                    request_count=request_count,
                    timeout_seconds=0.1 if failure == "timeout" else 5,
                )
        assert received == request_count
    finally:
        await runner.cleanup()
