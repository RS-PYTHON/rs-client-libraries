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

"""Test whole payload generation using payload_builder.py, payload_generator.py, the storage configuration, ..."""

import json
import re
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import pytest_responses  # pylint: disable=unused-import # noqa: F401 # used to avoid adding @responses.activate
import yaml
from prefect import flow
from pystac import Item

from rs_common.logging import Logging
from rs_workflows import (
    on_demand_processing,
)
from rs_workflows.flow_utils import (
    DprProcessIn,
    FlowEnv,
    FlowEnvArgs,
    RetryConfig,
)
from rs_workflows.payload_generator import RSPY_CATALOG_BUCKET
from tests.conftest import (
    MOCKED_BUCKET,
    OWNER_ID,
)
from tests.test_utils import setup_worklow_test_env

CONFIG_DIR = Path(__file__).parent / "resources/test_payload"
DASK_CLUSTER_LABEL = "DASK_CLUSTER_LABEL"
UUID_PATTERN = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"

logger = Logging.default(__name__)


#########
# Tests #
#########

# Test parameters for tasktable 1 and 2
TASK_TABLE1 = ["parameter-call-test1.json", "tasktable-test1.json", "tasktable1"]
TASK_TABLE2 = ["parameter-call-test2.json", "tasktable-test2.json", "tasktable2"]
PIPELINES1 = ["s1_l0_full"]
PIPELINES2 = ["ARD_DEM_ONLY_PIPELINE", "ARD_REFERENCE_PIPELINE", "SLC_.1_CSL__1", "SLC__1_GSL__1", "SLC__1_NRB__1"]
IDS = [f"{TASK_TABLE1[-1]}-{p}" for p in PIPELINES1] + [f"{TASK_TABLE2[-1]}-{p}" for p in PIPELINES2]


@pytest.mark.parametrize(
    "dpr_params_filename,tasktable_filename,payload_filename,pipeline",
    [
        TASK_TABLE1 + [PIPELINES1[0]],
        TASK_TABLE2 + [PIPELINES2[0]],
        TASK_TABLE2 + [PIPELINES2[1]],
        TASK_TABLE2 + [PIPELINES2[2]],
        TASK_TABLE2 + [PIPELINES2[3]],
        TASK_TABLE2 + [PIPELINES2[4]],
    ],
    ids=IDS,
)
@pytest.mark.parametrize(
    "mocked_stac_catalog_get_collection",
    [
        [
            # test case 1
            "ax___fro_ax",
            "ax___osf_ax",
            "s01-cadip-session",
            # test case 2 and 3
            "oper_mpl_orbsct",
            "S1A-aux-GIP_TILPAR",
            "iw_eta__ax",
        ],
    ],
    indirect=True,
    ids=[""],
)
@pytest.mark.parametrize(
    "mocked_stac_catalog_search_inside_collection",
    [
        [
            "auxip",
            [
                "catalog",
                [
                    # test case 1
                    "ax___fro_ax",
                    "ax___osf_ax",
                    "s01-cadip-session",
                    # test case 2 and 3
                    "oper_mpl_orbsct",
                    "S1A-aux-GIP_TILPAR",
                    "iw_eta__ax",
                ],
            ],
            "edh",
        ],
    ],
    indirect=True,
    ids=[""],
)
@pytest.mark.parametrize(
    "storage_configuration",
    [CONFIG_DIR / "storage-test.json"],
    indirect=True,
    ids=[""],
)
async def test_whole_payload(
    request,
    mocker,
    dpr_params_filename: str,  # file that contains input parameters for executing the 'dpr-process' flow
    tasktable_filename: str,  # file that contains the tasktable
    payload_filename: str,  # file that contains the generated payload
    pipeline: str,  # pipeline to test
    mocked_rspy_landing_pages,  # /auxip, /cadip, /catalog, /...
    mocked_stac_catalog_get_collection,  # /catalog/collections[/...]
    mocked_stac_catalog_search_inside_collection,  # /auxip/search[/...], /catalog/search[/...]
    mocked_staging_response,  # /processes/staging/execution, /jobs/{job_id}
    storage_configuration,
    _mock_os_env,
):  # pylint: disable=unused-argument
    """Test whole payload generation"""

    # Mocks
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[["*", "*", "*", "90", RSPY_CATALOG_BUCKET]],
    )
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, f"s3://{MOCKED_BUCKET}/S1CADUS"),
    )
    mocker.patch(
        "rs_workflows.on_demand_processing.resolve_stac_input_path",
        return_value=(None, f"s3://{MOCKED_BUCKET}/S1CADUS"),
    )
    await setup_worklow_test_env()

    # Read input parameters
    with open(CONFIG_DIR / dpr_params_filename, encoding="utf-8") as opened:
        params = json.load(opened)

    # Init input parameters
    dpr_input = DprProcessIn(
        env=FlowEnvArgs(owner_id=OWNER_ID),
        processor_name="mockup",
        processor_version="1.0",
        dask_cluster_label=DASK_CLUSTER_LABEL,
        s3_payload_file=f"s3://{MOCKED_BUCKET}/payload.yaml",
        **params,
        pipeline=pipeline,
    )

    # Read tasktable
    with open(str(CONFIG_DIR / tasktable_filename), encoding="utf-8") as opened:
        task_table = json.load(opened)

    @flow(name="process-generic")
    async def from_a_flow() -> tuple:
        """Build and generate the payload file from a prefect flow"""
        payload_task, source_items = on_demand_processing.build_and_generate_payload(
            logger,
            flow_env=FlowEnv(dpr_input.env),
            task_table=task_table,
            dpr_input=dpr_input,
            retry_config=RetryConfig(staging_retries=0, staging_retry_delay=0),
        )
        return payload_task.result(), source_items

    # The process-s1-ard-reference flow allocates the folder of the REFERENCE_DB generated by the reference pipeline
    reference_db_path = None
    if pipeline == "ARD_REFERENCE_PIPELINE":
        reference_db_path = f"s3://{RSPY_CATALOG_BUCKET}/{OWNER_ID}/s01_adf_refdb/{uuid4()}"
    token = on_demand_processing.S1ARD_REFERENCE_DB_PATH.set(reference_db_path)
    # The nominal pipelines read the REFERENCE_DB item, from which their products are derived
    reference_db_item = Item("refdb", None, None, datetime(2026, 4, 8), {}) if reference_db_path else None
    item_token = on_demand_processing.S1ARD_REFERENCE_DB_ITEM.set(reference_db_item)
    try:
        payload, source_items = await from_a_flow()
    finally:
        on_demand_processing.S1ARD_REFERENCE_DB_ITEM.reset(item_token)
        on_demand_processing.S1ARD_REFERENCE_DB_PATH.reset(token)
    if reference_db_item:
        assert source_items["REFERENCE_DB"] == [reference_db_item]
    else:
        assert "REFERENCE_DB" not in source_items
    payload_dict = payload.dump(reveal_secrets=True)

    # Remove random uuids from output paths, keeping their extension, e.g. .zarr: the uuid of the S3 outputs, or the
    # uuid of the run folder of the shared disk outputs, e.g. <folder>/<uuid>/cslcs.zarr
    for product in payload_dict["io"]["output_products"] + payload_dict["io"]["adfs"]:
        product["path"] = re.sub(UUID_PATTERN, "00000000-0000-0000-0000-000000000001", product["path"])

    for step in payload_dict["workflow"]:
        parameters = step.get("parameters", {})
        if step["active"] and "temporary_path" in parameters:
            path = Path(parameters["temporary_path"])
            assert UUID(path.name).version == 4
            parameters["temporary_path"] = re.sub(
                UUID_PATTERN,
                "00000000-0000-0000-0000-000000000001",
                str(path),
            )

    # Write result
    with open(
        CONFIG_DIR / f"generated-payload-{payload_filename}-{pipeline}.yml",
        "w",
        encoding="utf-8",
    ) as opened:
        opened.write(yaml.dump(payload_dict, default_flow_style=False, sort_keys=False))

    # Compare with reference
    with open(CONFIG_DIR / f"reference-payload-{payload_filename}-{pipeline}.yml", encoding="utf-8") as opened:
        reference = yaml.safe_load(opened)
    assert payload_dict == reference


def test_add_adf_payload_sources():
    """The ADFs that share a name are lineage sources by their payload identifier, e.g. ETAD_1 and ETAD_2."""
    etad_1, etad_2, dem = (Item(name, None, None, datetime(2026, 4, 8), {}) for name in ("etad1", "etad2", "dem"))
    adfs = {("ETAD", "folder", "s3://b/etad/2"), ("ETAD", "folder", "s3://b/etad/1"), ("DEM", "folder", "https://dem")}
    adf_path_items = {
        ("ETAD", "s3://b/etad/1"): [etad_1],
        ("ETAD", "s3://b/etad/2"): [etad_2],
        ("DEM", "https://dem"): [dem],
    }
    source_items: dict = {"ETAD": [etad_2, etad_1], "DEM": [dem]}

    on_demand_processing.add_adf_payload_sources(source_items, adfs, adf_path_items)

    # The paths are sorted to number the ADFs, as in the payload
    assert source_items == {"ETAD": [etad_2, etad_1], "DEM": [dem], "ETAD_1": [etad_1], "ETAD_2": [etad_2]}
