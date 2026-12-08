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

"""Common code for the pytests."""

import base64
import io
import re
from importlib import import_module
from types import ModuleType
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
from PIL import Image

from rs_workflows.utils import dask, dpr
from rs_workflows.utils.dpr import ProcessorSettings

# Default settings of a processing, as read from its <processing_id>-default-setting Prefect variable
PROCESSOR_SETTINGS = {
    "processor": {"name": "s3_l1olci", "version": "1.0"},
    "pipeline": "ol1_eo",
    "priority": "high",
    "processing_mode": ["nrt"],
    "dask_cluster_name": "dask-processing",
    "auxiliary_product_to_collection_identifier": [
        {"product_type": "AX___OSF_AX", "collection_name": "ax___osf_ax"},
        {"source": "catalog", "product_type": "ADF_OLCAL", "collection_name": "adf-olci"},
    ],
    "generated_product_to_collection_identifier": [
        {"name": "S03OLCEFR", "product_type": "S03OLCEFR", "collection_name": "s03olcefr"},
    ],
}


def processor_settings(**updates) -> ProcessorSettings:
    """Default settings of a processing, with the given updates."""
    return ProcessorSettings.model_validate(PROCESSOR_SETTINGS | updates)


def flow_env_mock() -> MagicMock:
    """A FlowEnv mock whose start_span can be used as a context manager."""
    flow_env = MagicMock()
    flow_env.start_span.return_value.__enter__.return_value = MagicMock()
    return flow_env


# Env vars of the Dask gateway, that the FlowEnv reads from the Prefect blocks
DASK_ENV_VARS = {
    "DASK_GATEWAY_ADDRESS": "http://dask-gateway",
    "DASK_GATEWAY_PUBLIC": "https://dask-gateway.public",
    "JUPYTERHUB_API_TOKEN": "jupyterhub-token",
}


def patch_dask_env_read_by_flow_env(
    mocker,
    monkeypatch,
    module: ModuleType,
    settings: dict,
) -> tuple[MagicMock, MagicMock]:
    """
    Run the real `load_processor_settings` and `is_dask_cluster_running` from a flow module, with the Dask env vars
    set only once the FlowEnv of the flow is created, like in a Prefect worker where the FlowEnv reads them from the
    Prefect blocks. So the settings can be loaded only if the flow creates its FlowEnv first, otherwise
    `KeyError('DASK_GATEWAY_ADDRESS')` is raised.

    Args:
        mocker: pytest-mock fixture.
        monkeypatch: pytest monkeypatch fixture.
        module: Flow module, that imports `FlowEnv` and `load_processor_settings`.
        settings: Settings returned by the `<processing_id>-default-setting` Prefect variable.

    Returns:
        The mocked FlowEnv and Dask gateway classes.
    """
    for key in DASK_ENV_VARS:
        monkeypatch.delenv(key, raising=False)

    flow_env = flow_env_mock()

    def read_prefect_blocks(*_args, **_kwargs):
        for key, value in DASK_ENV_VARS.items():
            monkeypatch.setenv(key, value)
        return flow_env

    flow_env_class = mocker.patch.object(module, "FlowEnv", side_effect=read_prefect_blocks, return_value=flow_env)
    mocker.patch.object(module, "load_processor_settings", new=dpr.load_processor_settings)
    mocker.patch.object(dpr, "check_collections_exist", new=AsyncMock())
    mocker.patch.object(dpr.Variable, "aget", new=AsyncMock(return_value=settings))
    mocker.patch.object(dask, "JupyterHubAuth")
    mocker.patch.object(dask, "acreate_markdown_artifact", new=AsyncMock())
    gateway = mocker.patch.object(dask, "Gateway")
    gateway.return_value.list_clusters.return_value = [
        MagicMock(options={"cluster_name": name}, status=2)  # 2 = RUNNING
        for name in (settings["dask_cluster_name"], dpr.DASK_CLUSTER_STAGING)
    ]
    return flow_env_class, gateway


def json_landing_page(href: str, user_collection: str, service="catalog", conforms_to=True):
    """Return the catalog landing page."""

    conforms_to_dict = (
        {
            "conformsTo": [
                "https://api.stacspec.org/v1.0.0-rc.3/ogcapi-features/extensions/transaction",
                "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/oas30",
                "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/features-filter",
                "http://www.opengis.net/spec/cql2/1.0/conf/cql2-json",
                "https://api.stacspec.org/v1.0.0/item-search#sort",
                "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/core",
                "https://api.stacspec.org/v1.0.0/ogcapi-features",
                "http://www.opengis.net/spec/ogcapi-features-1/1.0/conf/geojson",
                "https://api.stacspec.org/v1.0.0-rc.2/item-search#context",
                "http://www.opengis.net/spec/cql2/1.0/conf/basic-cql2",
                "https://api.stacspec.org/v1.0.0/collections",
                "https://api.stacspec.org/v1.0.0/item-search",
                "https://api.stacspec.org/v1.0.0/item-search#query",
                "https://api.stacspec.org/v1.0.0/item-search#fields",
                "https://api.stacspec.org/v1.0.0/core",
                "http://www.opengis.net/spec/ogcapi-features-3/1.0/conf/filter",
                "https://api.stacspec.org/v1.0.0-rc.2/item-search#filter",
                "http://www.opengis.net/spec/cql2/1.0/conf/cql2-text",
                "https://api.stacspec.org/v1.0.0/item-search",
            ],
        }
        if conforms_to
        else {}
    )

    return {
        "type": "Catalog",
        "id": "stac-fastapi",
        "title": "stac-fastapi",
        "description": "stac-fastapi",
        "stac_version": "1.1.0",
        **conforms_to_dict,
        "links": [
            {"rel": "self", "type": "application/json", "href": f"{href}/{service}/"},
            {"rel": "root", "type": "application/json", "href": f"{href}/{service}/"},
            {"rel": "data", "type": "application/json", "href": f"{href}/{service}/collections"},
            {
                "rel": "conformance",
                "type": "application/json",
                "title": "STAC/WFS3 conformance classes implemented by this server",
                "href": f"{href}/conformance",
            },
            {
                "rel": "search",
                "type": "application/geo+json",
                "title": "STAC search",
                "href": f"{href}/{service}/search",
                "method": "GET",
            },
            {
                "rel": "search",
                "type": "application/geo+json",
                "title": "STAC search",
                "href": f"{href}/{service}/search",
                "method": "POST",
            },
            {
                "rel": "child",
                "type": "application/json",
                "title": "{user_collection}",
                "href": f"{href}/{service}/collections/{user_collection}",
            },
            {
                "rel": "service-desc",
                "type": "application/vnd.oai.openapi+json;version=3.0",
                "title": "OpenAPI service description",
                "href": f"{href}/api",
            },
            {
                "rel": "service-doc",
                "type": "text/html",
                "title": "OpenAPI service documentation",
                "href": f"{href}/api.html",
            },
        ],
        "stac_extensions": [],
    }


# Libraries only installed in the image of the flow runs, e.g. to generate the quicklooks
RUNNER_ONLY_MODULES = (
    "sentineltoolbox",
    "sentineltoolbox.api",
    "rasterio",
    "rasterio.control",
    "rasterio.enums",
    "rasterio.transform",
    "rasterio.warp",
)


def import_with_runner_only_mocks(*module_names: str) -> list[ModuleType]:
    """
    Import modules that import the runner-only libraries, replaced by mocks, and restore the module registry
    afterwards.
    """
    with patch.dict("sys.modules", {name: MagicMock() for name in RUNNER_ONLY_MODULES}):
        # Resolve through sys.modules: restoring patch.dict can leave stale package attributes.
        return [import_module(name) for name in module_names]


def quicklook_artifact_image(artifact: AsyncMock) -> np.ndarray:
    """Return the pixels of the PNG image embedded as a data URI in the quicklook Prefect artifact."""
    artifact.assert_awaited_once()
    assert artifact.await_args is not None
    match = re.search(r"!\[[^]]*\]\(data:image/png;base64,([^)]+)\)", artifact.await_args.kwargs["markdown"])
    assert match, "The artifact has no embedded PNG image"
    with Image.open(io.BytesIO(base64.b64decode(match.group(1)))) as image:
        assert image.mode == "RGBA"
        return np.asarray(image)
