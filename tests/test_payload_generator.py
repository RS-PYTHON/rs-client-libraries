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

"""Test the payload_generator module"""

import json
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from pystac import Asset, Item

from rs_client.ogcapi.dpr_client import DprProcessor
from rs_workflows.flow_utils import (
    DprProcessIn,
    FlowEnvArgs,
    FlowEnvProcess,
    FlowGeneratedProduct,
    FlowInputProduct,
    InstrumentMode,
    WriteEngine,
    get_instrument_mode,
    select_generated_products,
)
from rs_workflows.on_demand_processing import build_output_lineage
from rs_workflows.payload_builder import TaskTableError, build_unit_list
from rs_workflows.payload_generator import (  # load_store_params_from_config,
    DATA_EDH_DOMAIN,
    EDH_API_KEY_ENV_VAR,
    _expand_workflow_adfs,
    build_adfs,
    build_input_products,
    build_output_products,
    build_payload,
    build_workflow_step,
    fetch_csv_from_endpoint,
    find_s3_output_bucket,
    generate_payload,
    get_first_asset_dir,
    get_io,
    resolve_stac_input_path,
    run_temporary_folder,
    wildcard_match,
)
from rs_workflows.payload_template import (
    AdfConfig,
    GeneralConfiguration,
    InputProduct,
    IOConfig,
    OutputProduct,
    PayloadSchema,
    StoreParams,
    WorkflowStep,
)
from rs_workflows.storage_configuration import StorageConfig
from rs_workflows.utils.utils import adf_product_root
from tests.conftest import CONFIG_KWARGS


# build_workflow_step
@pytest.mark.parametrize("selected_adfs", [[], [AdfConfig(id="fpo", path="s3://bucket/fpo")]])
def test_output_lineage_optional_adf(selected_adfs):
    """Only selected optional ADFs contribute to downstream output lineage."""
    payload = PayloadSchema(
        io=IOConfig(
            input_products=[InputProduct(id="cadus", path="s3://bucket/input", engine="cadu")],
            output_products=[OutputProduct(id="final", path="s3://bucket/output", engine="cpm_zarr")],
            adfs=selected_adfs,
        ),
        workflow=[
            WorkflowStep(
                name="S1L0Processor.1",
                inputs={"input": "cadus"},
                adfs={"fpo": "fpo"},
                outputs={"output": "raw"},
            ),
            WorkflowStep(
                name="next.1",
                inputs={"input": "S1L0Processor.1.raw"},
                outputs={"output": "final"},
            ),
        ],
    )

    assert build_output_lineage(payload) == {"final": {"cadus"} | {adf.id for adf in selected_adfs}}


def test_build_workflow_step_valid(sample_unit):
    """
    Test that a valid unit dictionary is correctly transformed into a WorkflowStep.
    Verifies all fields: name, module, inputs, adfs, outputs, and regex handling.
    """
    step = build_workflow_step(sample_unit)

    assert isinstance(step, WorkflowStep)
    assert step.name == "unit1.1"
    assert step.module == "module1"
    assert step.inputs == {"S1CADUS": "S1CADUS", "S3CADUS": "S3CADUS"}
    assert step.adfs == {"ADF1": "ADF1"}
    assert step.outputs == {"*.tif": "output1", "output2": "output2"}
    assert step.processing_unit == "unit1"
    assert step.parameters == {"testparam": "testvalue"}


@pytest.mark.parametrize(
    ("selected", "expected"),
    [
        ({"output1"}, {"*.tif": "output1"}),
        ({"output2"}, {"output2": "output2"}),
        (set(), None),
        ({"unknown"}, None),
    ],
)
def test_build_workflow_step_selected_outputs(sample_unit, selected, expected):
    """Only selected names are mapped, preserving task table regexes."""
    step = build_workflow_step(sample_unit, selected)

    assert step.outputs == expected


@pytest.mark.parametrize("optional_present", [False, True])
def test_build_workflow_step_optional_pipeline_input(sample_unit, optional_present):
    """A missing optional input does not create a bad reference in payaload"""
    sample_unit["input_products"] = [
        {"name": "S3OLCIL0_1", "origin": "pipeline_input", "mandatory": True},
        {"name": "S3OLCIL0_3", "origin": "pipeline_input", "mandatory": False},
    ]
    available = {"S3OLCIL0_1"}
    if optional_present:
        available.add("S3OLCIL0_3")
    step = build_workflow_step(sample_unit, {"output1"}, available_input_names=available)
    payload = PayloadSchema(
        workflow=[step],
        io=IOConfig(
            input_products=[InputProduct(id=name, path=f"s3://bucket/{name}", engine="cpm_zarr") for name in available],
            output_products=[OutputProduct(id="output1", path="s3://bucket/output", engine="cpm_zarr")],
        ),
    )

    assert build_output_lineage(payload) == {"output1": available}


def test_build_workflow_step_missing_key_raises():
    """
    Test that missing required keys in the unit (e.g., 'name') raise a clear ValueError.
    """
    with pytest.raises(ValueError, match="Key 'name' not found"):
        build_workflow_step({"module": "no_name"})


# ----------------------------------------------------------------------

# get_io  (now receives flow_env)


def test_get_io_builds_input_and_output(
    sample_unit,
    mock_dpr_process_in,
    mock_store_params,
    flow_env,  # contains catalog_client inside
    mocker,
    _mock_os_env,
):
    """
    Test that get_io correctly builds InputProduct and OutputProduct objects.
    Mocks STAC item resolution and S3 bucket lookup to isolate logic.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "s3://mocked/cadip_session"),
    )
    # the fetch_csv_from_endpoint function also needs to be mocked; otherwise,
    # it will fail to fetch the file and the test will not pass.
    # this function is already tested separately.
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[],
    )
    mocker.patch(
        "rs_workflows.payload_generator.find_s3_output_bucket",
        return_value="mocked-output-bucket",
    )
    mocker.patch(
        "rs_workflows.payload_generator.uuid4",
        return_value="00000000-0000-0000-0000-000000000000",
    )

    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.get_storage_for_specific_product.return_value = "s3"
    mock_storage_config.get_storage_kind.return_value = "obs"

    inputs, outputs = get_io(
        sample_unit,
        mock_dpr_process_in,
        flow_env,
        mock_storage_config,
        [],
    )

    assert len(inputs) == 2
    assert isinstance(inputs[0], InputProduct)
    assert inputs[0].id == "S1CADUS"
    assert inputs[0].path == "s3://mocked/cadip_session"
    assert inputs[1].id == "S3CADUS"
    assert inputs[1].path == "s3://mocked/cadip_session"

    assert len(outputs) == 2
    assert isinstance(outputs[0], OutputProduct)
    assert outputs[0].id == "output1"
    assert outputs[0].path == "s3://mocked-output-bucket/test-owner/s1a_iw_grdh_1s/00000000-0000-0000-0000-000000000000"
    assert outputs[1].id == "output2"
    assert (
        outputs[1].path
        == "s3://mocked-output-bucket/test-owner/OUTPUT_COLLECTION_GRDH/00000000-0000-0000-0000-000000000000"
    )


def test_get_io_missing_field_raises(mock_dpr_process_in, mock_store_params, flow_env, mocker):
    """
    Test that malformed input_products (missing 'name' or 'origin') raise RuntimeError.
    """
    # the fetch_csv_from_endpoint function also needs to be mocked; otherwise,
    # it will fail to fetch the file and the test will not pass.
    # this function is already tested separately.
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[],
    )
    bad_unit = {
        "input_products": [{"engine": "s3_cache"}],  # missing name/origin
        "output_products": [],
    }
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params

    with pytest.raises(RuntimeError):
        get_io(bad_unit, mock_dpr_process_in, flow_env, mock_storage_config, [])


# ----------------------------------------------------------------------

# generate_payload (task wrapper)


@pytest.mark.parametrize(
    "staging_options",
    [
        {},
        {"triggering__stage_s3_outputs": False},
        {
            "triggering__stage_s3_outputs": True,
            "triggering__stage_s3_temporary_prefix": True,
            "triggering__stage_s3_outputs_min_size": 1048576,
            "triggering__stage_s3_memory_fit_safety_ratio": 0.1,
        },
    ],
)
@pytest.mark.parametrize(
    "processor_name, expected_logging",
    [
        (DprProcessor.S1L0, ["/opt/dask-l0/logging_config.yaml"]),
        (DprProcessor.S3L0, ["/opt/dask-l0/logging_config.yaml"]),
    ],
)
def test_generate_payload_success(
    mocker,
    sample_unit,
    mock_dpr_process_in,
    flow_env,
    processor_name,
    expected_logging,
    _mock_os_env,
    staging_options,
):
    """
    Test successful end-to-end payload generation for a normal processor.
    Mocks store params and get_io; verifies structure and logging.
    """
    mock_store_params = StoreParams(storage_options=None)
    mock_storage_config = MagicMock(job_identifier=uuid4())
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    # Use the input model's actual defaults, as when Prefect omits these options.
    staging_input = DprProcessIn.model_construct(**staging_options)
    staging_keys = (
        "triggering__stage_s3_outputs",
        "triggering__stage_s3_temporary_prefix",
        "triggering__stage_s3_outputs_min_size",
        "triggering__stage_s3_memory_fit_safety_ratio",
    )
    expected_staging = dict(zip(staging_keys, (True, False, 0, 0.0001))) | staging_options
    for key in staging_keys:
        setattr(mock_dpr_process_in, key, getattr(staging_input, key))

    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=mock_storage_config,
    )
    mocker.patch(
        "rs_workflows.payload_generator.get_io",
        return_value=([], []),
    )
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[],
    )

    mock_logger = MagicMock()
    mocker.patch("rs_workflows.payload_generator.get_logger", return_value=mock_logger)

    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)

    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[("ADF1", "file", "s3://bucket/adf1")],
        dpr_process_in=mock_dpr_process_in,
    )

    assert isinstance(payload, PayloadSchema)
    assert isinstance(payload.io, IOConfig)
    assert isinstance(payload.general_configuration, GeneralConfiguration)
    assert payload.general_configuration is not None
    general_configuration = payload.general_configuration.dump()
    assert "temporary__folder_local" not in general_configuration
    assert general_configuration["logging__level"] == general_configuration["logging__progress_level"]
    assert {key: general_configuration[key] for key in staging_keys} == expected_staging
    assert "logging" not in general_configuration
    assert general_configuration["triggering__use_basic_logging"] is True
    assert len(payload.workflow or []) == 1
    assert payload.io.adfs[0].id == "ADF1"
    assert payload.io is not None
    assert all(adf.id != "adf_l0cfg" for adf in payload.io.adfs)
    assert payload.logging is None
    assert payload.config is None
    mock_logger.info.assert_any_call("Building workflow and I/O sections")
    mock_logger.info.assert_any_call("Building the payload")

    # test the s1 l0 specific logging path
    mock_dpr_process_in.processor_name = processor_name

    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[("ADF1", "file", "s3://bucket/adf1")],
        dpr_process_in=mock_dpr_process_in,
    )
    assert payload.io is not None
    assert payload.logging == expected_logging
    assert any(
        adf.id == "adf_l0cfg" and adf.path == f"/opt/dask-l0/{processor_name.value[:2]}_adf_l0cfg.json"
        for adf in payload.io.adfs
    )
    expected_config = ["/opt/dask-l0/s3_adf_l0cfg.json"] if processor_name == DprProcessor.S3L0 else None
    assert payload.config == expected_config


@pytest.mark.parametrize("processor_name", [DprProcessor.S3L0, DprProcessor.S3L1OLCI, DprProcessor.S3L2OLCI])
@pytest.mark.parametrize("worker_path", [None, "/mnt/worker"])
def test_generate_payload_shared_temporary_paths(
    mocker,
    sample_unit,
    mock_dpr_process_in,
    flow_env,
    _mock_os_env,
    processor_name,
    worker_path,
):
    """The payload keeps client and worker paths distinct and omits the optional worker path. The processor writes its
    temporary files in a folder of the run, deleted by the flow after the run."""
    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=MagicMock(default_adfs_storage="s3", job_identifier=UUID("00000000-0000-4000-8000-000000000001")),
    )
    mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    mocker.patch("rs_workflows.payload_generator.fetch_csv_from_endpoint", return_value=[])
    mocker.patch("rs_workflows.payload_generator.get_logger", return_value=MagicMock())
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=MagicMock())
    mock_dpr_process_in.processor_name = processor_name
    mock_dpr_process_in.temporary_folder = "/mnt/client"
    mock_dpr_process_in.temporary_folder_local = worker_path
    mock_dpr_process_in.temporary_shared = True

    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )
    config = payload.dump()["general_configuration"]
    assert config["triggering__temporary_shared"] is True
    path = Path(config["temporary__folder"])
    assert path.parent == Path("/mnt/client/00000000-0000-4000-8000-000000000001/temporary")
    assert UUID(path.name).version == 4
    assert "autoclean_temporary_folder" not in config
    assert payload.general_configuration is not None
    assert payload.general_configuration.autoclean_temporary_folder is True
    if worker_path is None:
        assert "temporary__folder_local" not in config
    else:
        assert config["temporary__folder_local"] == worker_path


@pytest.mark.parametrize(
    "temporary_folder, expected",
    [
        (None, None),
        ("", ""),
        (
            "/mnt/share/ads-01",
            "/mnt/share/ads-01/00000000-0000-4000-8000-000000000001/temporary/"
            + "00000000-0000-4000-8000-000000000002",
        ),
        (
            "file:///mnt/share/ads-01",
            "file:///mnt/share/ads-01/00000000-0000-4000-8000-000000000001/temporary/"
            + "00000000-0000-4000-8000-000000000002",
        ),
        ("s3://bucket/tmp", "s3://bucket/tmp"),
    ],
)
def test_run_temporary_folder(temporary_folder, expected):
    """Only a temporary folder on a disk gets a folder of the run, the flow can't delete the S3 folders."""
    assert (
        run_temporary_folder(
            temporary_folder,
            UUID("00000000-0000-4000-8000-000000000001"),
            UUID("00000000-0000-4000-8000-000000000002"),
        )
        == expected
    )


@pytest.mark.parametrize("olci_processor", [DprProcessor.S3L1OLCI, DprProcessor.S3L2OLCI])
def test_generate_payload_sets_datatree_and_default_filename_only_for_olci(
    mocker,
    sample_unit,
    mock_dpr_process_in,
    flow_env,
    _mock_os_env,
    olci_processor,
):
    """
    OLCI requires these triggering options, but they must not be emitted for other processors.
    """
    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=MagicMock(default_adfs_storage="s3", job_identifier=uuid4()),
    )
    mocker.patch(
        "rs_workflows.payload_generator.get_io",
        return_value=(
            [InputProduct(id="input", path="s3://mocked/input", engine="s3_cache")],
            [OutputProduct(id="output", path="s3://mocked/output", engine="s3_cache")],
        ),
    )
    mocker.patch("rs_workflows.payload_generator.fetch_csv_from_endpoint", return_value=[])
    mocker.patch("rs_workflows.payload_generator.get_logger", return_value=MagicMock())
    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)

    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )
    assert payload.general_configuration is not None
    general_configuration = payload.general_configuration.dump()
    assert "triggering__use_datatree" not in general_configuration
    assert "triggering__use_default_filename" not in general_configuration

    mock_dpr_process_in.processor_name = olci_processor
    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )
    assert payload.general_configuration is not None
    general_configuration = payload.general_configuration.dump()
    assert payload.io is not None
    assert all(adf.id != "adf_l0cfg" for adf in payload.io.adfs)
    assert general_configuration["triggering__use_datatree"] is True
    assert general_configuration["triggering__use_default_filename"] is True


@pytest.mark.parametrize("max_concurrency", [None, 1, 128])
def test_generate_payload_sets_the_upload_max_concurrency(
    mocker,
    sample_unit,
    mock_dpr_process_in,
    flow_env,
    _mock_os_env,
    max_concurrency,
):
    """The S3 upload concurrency of the process options is in the general configuration, only when it is set."""
    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=MagicMock(default_adfs_storage="s3", job_identifier=uuid4()),
    )
    mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    mocker.patch("rs_workflows.payload_generator.fetch_csv_from_endpoint", return_value=[])
    mocker.patch("rs_workflows.payload_generator.get_logger", return_value=MagicMock())
    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)
    mock_dpr_process_in.env = FlowEnvArgs(
        owner_id="test-owner",
        process=FlowEnvProcess(triggering__stage_s3_upload_max_concurrency=max_concurrency),
    )

    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )

    assert payload.general_configuration is not None
    general_configuration = payload.general_configuration.dump()
    if max_concurrency is None:
        assert "triggering__stage_s3_upload_max_concurrency" not in general_configuration
    else:
        assert general_configuration["triggering__stage_s3_upload_max_concurrency"] == max_concurrency


def test_generate_payload_missing_key_raises(mocker, mock_dpr_process_in, flow_env, _mock_os_env):
    """
    Test that a unit missing 'name' raises ValueError during payload generation.
    """
    mock_store_params = StoreParams(storage_options=None)
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params

    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=mock_storage_config,
    )
    mocker.patch(
        "rs_workflows.payload_generator.fetch_csv_from_endpoint",
        return_value=[],
    )

    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)

    bad_unit = {"module": "no_name", "input_products": [], "output_products": []}
    with pytest.raises(ValueError, match="Key 'name' not found"):
        generate_payload.fn(
            flow_env=flow_env,
            unit_list=[bad_unit],
            adfs=[],
            dpr_process_in=mock_dpr_process_in,
        )


def test_generate_payload_deduplicates_io(mocker, sample_unit, mock_dpr_process_in, flow_env, _mock_os_env):
    """
    When two units share the same input/output product id, generate_payload must
    include each id only once in the payload (regression test for the duplicate
    input_products bug).
    """
    shared_input = InputProduct(id="slcs", path="s3://bucket/slcs", engine="s3_cache")
    shared_output = OutputProduct(id="out1", path="s3://bucket/out1", engine="s3_cache")

    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=MagicMock(default_adfs_storage="s3", job_identifier=uuid4()),
    )
    mocker.patch(
        "rs_workflows.payload_generator.get_io",
        return_value=([shared_input], [shared_output]),
    )
    mocker.patch("rs_workflows.payload_generator.fetch_csv_from_endpoint", return_value=[])
    mocker.patch("rs_workflows.payload_generator.get_logger", return_value=MagicMock())
    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)

    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[sample_unit, sample_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )

    assert payload.io is not None
    assert len(payload.io.input_products) == 1
    assert payload.io.input_products[0].id == "slcs"
    assert payload.io is not None
    assert len(payload.io.output_products) == 1
    assert payload.io.output_products[0].id == "out1"


# ----------------------------------------------------------------------

# Mock-up processor path


def test_generate_payload_mockup_processor(mocker, flow_env, mock_dpr_process_in, _mock_os_env):
    """
    Test the MOCKUP processor path uses the generic payload generation.
    """
    mockup_unit = {
        "name": "single_unit",
        "module": "l0.s1.mockup_processor",
        "input_products": [{"name": "S1CADUS", "origin": "pipeline_input", "engine": "cadu"}],
        "input_adfs": [],
        "output_products": [{"name": "S03OLCL0_", "engine": "cpm_zarr"}],
    }
    mocker.patch(
        "rs_workflows.payload_generator.StorageConfig",
        return_value=MagicMock(default_adfs_storage="s3", job_identifier=uuid4()),
    )
    mocker.patch(
        "rs_workflows.payload_generator.get_io",
        return_value=(
            [InputProduct(id="S1CADUS", path="s3://mocked/input", engine="cadu")],
            [OutputProduct(id="S03OLCL0_", path="s3://mocked/output", engine="cpm_zarr")],
        ),
    )
    mocker.patch("rs_workflows.payload_generator.fetch_csv_from_endpoint", return_value=[])
    mock_secret = MagicMock()
    mock_secret.get.return_value = {"S3_ACCESSKEY": "dummy", "S3_SECRETKEY": "dummy"}
    mocker.patch("rs_workflows.payload_generator.Secret.load", return_value=mock_secret)

    mock_dpr_process_in.processor_name = "MOCKUP"
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="S03OLCL0_", product_type="S03OLCL0_"),
    ]
    payload = generate_payload.fn(
        flow_env=flow_env,
        unit_list=[mockup_unit],
        adfs=[],
        dpr_process_in=mock_dpr_process_in,
    )
    assert isinstance(payload, PayloadSchema)
    assert any(step.module == "l0.s1.mockup_processor" for step in (payload.workflow or []))
    assert payload.workflow is not None
    assert payload.workflow[0].outputs == {"S03OLCL0_": "S03OLCL0_"}
    # make mypy happy with the follwing 3 asserts ....
    assert payload.io is not None
    assert payload.io.input_products is not None
    assert len(payload.io.input_products) > 0
    assert payload.io.input_products[0].id == "S1CADUS"
    assert "S03OLCL0_" in [op.id for op in payload.io.output_products]

    lineage = build_output_lineage(payload)
    assert lineage == {
        "S03OLCL0_": {"S1CADUS"},
    }


# ----------------------------------------------------------------------

# Helper functions added in payload_generator.py


def test_wildcard_match():
    """
    Test wildcard_match supports * for any substring.
    """
    assert wildcard_match("user_test", "*") is True
    assert wildcard_match("collection_user_test", "collection_*") is True
    assert wildcard_match("product_type_1", "product_type_1") is True
    assert wildcard_match("product_type_1", "product_type_2") is False
    assert wildcard_match("product_type_1", "product_type") is False
    assert wildcard_match("abcXYZdef", "abc*def") is True
    assert wildcard_match("abcdef", "abc*def") is True
    assert wildcard_match("xyz", "*xyz") is True
    assert wildcard_match("xyz", "xyz*") is True
    assert wildcard_match("xyz", "x*z") is True
    assert wildcard_match("axyz", "x*z") is False


def test_fetch_csv_success(_mock_get_success):
    """
    Tests that fetch_csv_from_endpoint successfully parses a valid CSV response.

    This test uses a mocked successful http get request that returns a well-formed
    csv payload encoded as JSON. The function is expected to:

    - correctly parse the CSV rows,
    - return a list of lists,
    - preserve field order,
    - contain the expected number of rows.
    """
    result = fetch_csv_from_endpoint("https://dummy-osam")
    assert len(result) == 4
    assert result[0] == ["*", "*", "*", "30", "rspython-ops-catalog-all-production"]


def test_fetch_csv_network_error(_mock_get_network_error):
    """
    Tests that network-related failures are converted into RuntimeError.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_fetch_csv_invalid_json(_mock_get_invalid_json):
    """
    Tests the behavior when the get response JSON cannot be decoded.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_fetch_csv_row_not_list(_mock_get_row_not_list):
    """
    Tests handling of rows that are not lists inside the returned JSON payload.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_fetch_csv_non_string(_mock_get_non_string):
    """
    Tests validation of non-string fields inside CSV rows.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_fetch_csv_row_wrong_length_too_short(_mock_get_row_wrong_length_too_short):
    """
    Tests handling of CSV rows that contain fewer than the required 5 fields.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_fetch_csv_row_wrong_length_too_long(_mock_get_row_wrong_length_too_long):
    """
    Tests handling of CSV rows that contain more than the required 5 fields.
    """
    with pytest.raises(RuntimeError):
        fetch_csv_from_endpoint("https://dummy-osam")


def test_find_s3_output_bucket(_mock_bucket_config_with_fallback):
    """
    Test bucket resolution logic with valid CSV data.
    """
    config_rows = fetch_csv_from_endpoint("https://dummy-osam")

    assert find_s3_output_bucket(config_rows, "test-owner", "my-coll", "L1") == "s3://owner-specific-bucket"

    assert find_s3_output_bucket(config_rows, "other", "other", "L1") == "s3://default-bucket"


def test_find_s3_output_bucket_no_fallback(_mock_bucket_config_no_fallback):
    """
    Test find_s3_output_bucket exception in case of no owner is to be found
    in the bucket resolution logic.
    """
    config_rows = fetch_csv_from_endpoint("https://dummy-osam")

    with pytest.raises(RuntimeError, match="Unable to determine the output bucket"):
        find_s3_output_bucket(config_rows, "nobody", "none", "NONE")


def test_find_s3_output_bucket_priority_1():
    """Test case for Priority 1: Exact match for owner_id and output_collection"""
    config_rows = [
        ["user1", "coll1", "*", "30", "bucket1"],
        ["user1", "*", "*", "30", "bucket2"],
        ["*", "*", "*", "30", "fallback"],
    ]
    assert find_s3_output_bucket(config_rows, "user1", "coll1", "type1") == "bucket1"


def test_find_s3_output_bucket_owner_fallback():
    """Test case for Priority 2: Match for owner_id only (coll_pat is *)"""
    config_rows = [
        ["user1", "other_coll", "*", "30", "bucket1"],
        ["user1", "*", "*", "30", "bucket2"],
        ["*", "*", "*", "30", "fallback"],
    ]
    assert find_s3_output_bucket(config_rows, "user1", "coll1", "type1") == "bucket2"


def test_find_s3_output_bucket_global_fallback():
    """Test case for Priority 3: Global fallback (*, *, *)"""
    config_rows = [
        ["other_user", "*", "*", "30", "bucket1"],
        ["*", "*", "*", "30", "fallback"],
    ]
    assert find_s3_output_bucket(config_rows, "user1", "coll1", "type1") == "fallback"


def test_find_s3_output_bucket_no_match():
    """Test case where no matching bucket is found"""
    config_rows = [
        ["other_user", "*", "*", "30", "bucket1"],
    ]
    with pytest.raises(RuntimeError, match="Unable to determine the output bucket"):
        find_s3_output_bucket(config_rows, "user1", "coll1", "type1")


def test_find_s3_output_bucket_priority_order():
    """Test case for complex priority order scenario"""
    config_rows = [
        ["*", "*", "*", "30", "fallback"],
        ["user1", "*", "*", "30", "bucket_owner"],
        ["user1", "coll1", "*", "30", "bucket_exact"],
    ]
    # Should get bucket_exact
    assert find_s3_output_bucket(config_rows, "user1", "coll1", "type1") == "bucket_exact"
    # Should get bucket_owner for other coll
    assert find_s3_output_bucket(config_rows, "user1", "other_coll", "type1") == "bucket_owner"
    # Should get fallback for other user
    assert find_s3_output_bucket(config_rows, "other_user", "other_coll", "other_type") == "fallback"


def test_get_first_asset_dir():
    """
    Test extraction of directory path from first asset href (S3 and local).
    """

    item = Item(
        id="test",
        geometry=None,
        bbox=None,
        datetime=None,
        properties={},
        stac_extensions=[],
        start_datetime=datetime(2023, 1, 1),
        end_datetime=datetime(2023, 1, 2),
    )
    item.add_asset(
        "name_of_asset",
        Asset(href="s3://catalog-bucket/items/asset.raw"),
    )
    assert get_first_asset_dir(item) == "s3://catalog-bucket/items"

    item.assets.clear()
    item.add_asset(
        "local",
        Asset(href="/local/abs/path/file.raw", media_type="application/octet-stream"),
    )
    assert get_first_asset_dir(item) == "/local/abs/path"


def test_resolve_stac_input_path(mocker, catalog_client):
    """
    Test resolve_stac_input_path returns the directory of the first asset
    from a STAC item (via get_first_asset_dir).
    """
    # Mock a real-looking STAC Item with one asset
    mock_asset = MagicMock(href="s3://catalog-bucket/items/item123/asset.raw")
    mock_item = MagicMock()
    mock_item.assets = {"data": mock_asset}

    # get_item returns our mock item
    mocker.patch.object(catalog_client, "get_item", return_value=mock_item)

    # get_first_asset_dir returns the directory (this is what the function uses)
    mocker.patch("rs_workflows.payload_generator.get_first_asset_dir", return_value="s3://catalog-bucket/items/item123")

    result_item, result_path = resolve_stac_input_path(catalog_client, "my-collection", "item123")

    assert result_item == mock_item
    assert result_path == "s3://catalog-bucket/items/item123"


# ----------------------------------------------------------------------

# build_input_products


def test_build_input_products_success(sample_unit, mock_store_params, mocker):
    """
    Test successful build of input products with specific storage configuration.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "s3://path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_storage_kind.return_value = "obs"
    mock_storage.get_store_params.return_value = mock_store_params

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    assert inputs[0].id == "S1CADUS"
    assert inputs[0].engine == "s3_cache"
    assert inputs[0].path == "s3://path/to/item"
    reader_params = inputs[0].reader_params
    assert isinstance(reader_params, StoreParams)
    assert reader_params.storage_options is not None
    assert reader_params.storage_options.name == "s3"
    assert reader_params.storage_options.config_kwargs == CONFIG_KWARGS


def test_build_input_products_success_multiple_inputs_regex(sample_unit, mock_store_params, mocker):
    """
    Test successful build of input products when multiple inputs share the same name (regex case).
    """
    # Mock STAC resolution to return different paths
    item1 = MagicMock(spec=Item)
    item1.get_self_href.return_value = "https://catalog/item1"

    item2 = MagicMock(spec=Item)
    item2.get_self_href.return_value = "https://catalog/item2"

    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        side_effect=[
            (item1, "s3://path/to/item1"),
            (item2, "s3://path/to/item2"),
        ],
    )

    # Create multiple input products with SAME name
    mock_dpr = MagicMock()
    mock_dpr.input_products = [
        FlowInputProduct(name="S1CADUS", item_id="item1", collection_name="coll"),
        FlowInputProduct(name="S1CADUS", item_id="item2", collection_name="coll"),
    ]

    # Mock storage config
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params

    # Ensure mock_store_params behaves like StoreParams
    assert isinstance(mock_store_params, StoreParams)

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    # Assertions
    assert len(inputs) == 1  # regex => single InputProduct

    input_product = inputs[0]
    assert input_product.id == "S1CADUS"
    assert input_product.engine == "s3_cache"
    assert input_product.path == "s3://path/to/"
    assert input_product.type == "regex"

    # Checks generated regex: EOPF reads it from the input itself, not from the reader params
    assert input_product.regex == r"(item1|item2)"
    assert input_product.multiplicity == 2
    assert isinstance(input_product.reader_params, StoreParams)
    dumped = input_product.model_dump(exclude_none=True)
    assert "regex" not in dumped["reader_params"]
    assert "multiplicity" not in dumped["reader_params"]


def test_build_input_products_multiple_inputs_forces_regex_type(sample_unit, mock_store_params, mocker):
    """Several inputs sharing a name give an input of type regex, even if the tasktable declares 'file'."""
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        side_effect=[(None, "s3://path/to/item1.zarr"), (None, "s3://path/to/item2.zarr")],
    )
    unit = deepcopy(sample_unit)
    unit["input_products"][0]["type"] = "file"
    mock_dpr = MagicMock()
    mock_dpr.input_products = [
        FlowInputProduct(name="S1CADUS", item_id="item1.zarr", collection_name="coll"),
        FlowInputProduct(name="S1CADUS", item_id="item2.zarr", collection_name="coll"),
    ]
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params

    inputs = build_input_products(unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    assert inputs[0].type == "regex"
    assert inputs[0].regex == r"(item1\.zarr|item2\.zarr)"
    assert inputs[0].multiplicity == 2


def test_build_input_products_missing_mapping(sample_unit):
    """
    Test that RuntimeError is raised when input product is not found in unit definition.
    """
    mock_dpr = MagicMock()
    # "UNKNOWN" is not in sample_unit's input_products
    mock_dpr.input_products = [FlowInputProduct(name="UNKNOWN", item_id="item_id", collection_name="coll_id")]

    with pytest.raises(RuntimeError, match="Couldn't find any input"):
        build_input_products(sample_unit, mock_dpr, MagicMock(), MagicMock())


def test_build_input_products_missing_storage(sample_unit, mocker):
    """
    Test that RuntimeError is raised when storage configuration cannot be resolved.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "s3://path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]
    # clear flags to avoid fallbacks triggering if checked before specific storage
    mock_dpr.unit = False
    mock_dpr.pipeline = False

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    # Ensure fallbacks also return None if called (though we disabled flags)
    mock_storage.get_storage_for_unit_section.return_value = None
    mock_storage.get_storage_for_pipeline_section.return_value = None

    with pytest.raises(RuntimeError, match="Couldn't find any storage configuration"):
        build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())


def test_build_input_products_fallback_storage_unit(sample_unit, mock_store_params, mocker):
    """
    Test fallback to unit section storage if specific product storage is missing.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "s3://path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]
    mock_dpr.unit = True  # Enable unit fallback
    mock_dpr.pipeline = False

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    mock_storage.get_storage_for_unit_section.return_value = "fallback_s3"
    mock_storage.get_store_params.return_value = mock_store_params

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    mock_storage.get_storage_for_unit_section.assert_called_with("input_products")
    mock_storage.get_store_params.assert_called_with("fallback_s3")


def test_build_input_products_fallback_storage_pipeline(sample_unit, mock_store_params, mocker):
    """
    Test fallback to pipeline section storage if specific product storage and unit fallback are missing.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "s3://path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]
    mock_dpr.unit = False
    mock_dpr.pipeline = True  # Enable pipeline fallback

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    mock_storage.get_storage_for_pipeline_section.side_effect = lambda section: {
        "pipeline_input": None,
        "other": "pipeline_s3",
    }[section]
    mock_storage.get_store_params.return_value = mock_store_params

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    mock_storage.get_storage_for_pipeline_section.assert_any_call("pipeline_input")
    mock_storage.get_storage_for_pipeline_section.assert_any_call("other")
    # store_name is forced to "s3" regardless of the pipeline resolution (temporary workaround)
    mock_storage.get_store_params.assert_called_with("s3")


# ----------------------------------------------------------------------

# build_adfs


def _set_edh_api_key(monkeypatch, edh_api_key=None):
    """Set the EarthDataHub API key env var, read by build_adfs, or remove it."""
    if edh_api_key:
        monkeypatch.setenv(EDH_API_KEY_ENV_VAR, edh_api_key)
    else:
        monkeypatch.delenv(EDH_API_KEY_ENV_VAR, raising=False)


def test_build_adfs_single_folder(mock_store_params):
    """Test ADFS of type 'folder' with a single file"""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"
    mock_storage_config.get_storage_kind.return_value = "obs"

    adfs = [
        ("adf1", "folder", "/data/myfolder/file1.txt"),
    ]

    result = build_adfs(mock_storage_config, adfs)

    assert len(result) == 1
    assert result[0].id == "adf1"
    assert result[0].path == "/data/myfolder"
    adf_params = result[0].adf_params
    assert isinstance(adf_params, StoreParams)
    assert adf_params.storage_options is not None
    assert adf_params.storage_options.config_kwargs == CONFIG_KWARGS


@pytest.mark.parametrize(
    "href, item_id, expected",
    [
        # S1 ETAD: the asset is the NetCDF file nested in the product
        (
            "s3://bucket/s1-l1-iw-etad/S1D_IW_ETA__AXDV_X_3356/measurement/S1D_IW_ETA__AXDV_X.nc",
            "S1D_IW_ETA__AXDV_X_3356",
            "s3://bucket/s1-l1-iw-etad/S1D_IW_ETA__AXDV_X_3356",
        ),
        # Orbit file staged in a folder named after the item: same result as the parent folder
        (
            "s3://bucket/s1-aux_poeorb/S1D_OPER_AUX_POEORB_X.EOF/S1D_OPER_AUX_POEORB_X.EOF",
            "S1D_OPER_AUX_POEORB_X.EOF",
            "s3://bucket/s1-aux_poeorb/S1D_OPER_AUX_POEORB_X.EOF",
        ),
        # No folder named after the item: keep the parent folder
        ("/data/myfolder/file1.txt", "other_id", "/data/myfolder"),
    ],
)
def test_build_adfs_folder_product_root(mock_store_params, href, item_id, expected):
    """ADFS of type 'folder' must point to the product root, not to the parent folder of a nested asset"""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"
    mock_storage_config.get_storage_kind.return_value = "obs"

    result = build_adfs(mock_storage_config, [("adf1", "folder", adf_product_root(href, item_id))])

    assert [adf.path for adf in result] == [expected]


def test_build_adfs_single_filename(mock_store_params):
    """Test ADFS of type 'file' with a single file"""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    adfs = [
        ("adf1", "file", "/data/file1.txt"),
    ]

    result = build_adfs(mock_storage_config, adfs)

    assert len(result) == 1
    assert result[0].id == "adf1"
    assert result[0].path == "/data/file1.txt"


def test_build_adfs_multiple_entries(mock_store_params):
    """Test ADFS with multiple files"""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    adfs = [
        ("adf1", "file", "/data/folder/file1.txt"),
        ("adf1", "file", "/data/folder/file2.txt"),
    ]

    result = build_adfs(mock_storage_config, adfs)

    # EOPF accepts a single path per ADF, without regex: one indexed ADF per file
    assert [(adf.id, adf.path) for adf in result] == [
        ("adf1_1", "/data/folder/file1.txt"),
        ("adf1_2", "/data/folder/file2.txt"),
    ]
    for adf in result:
        assert isinstance(adf.adf_params, StoreParams)
        dumped = adf.model_dump(exclude_none=True)
        assert "regex" not in dumped["adf_params"]
        assert "multiplicity" not in dumped["adf_params"]


def test_build_adfs_multiple_folders():
    """Several folder ADFs sharing a name keep their own product root, sorted by path"""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = None
    mock_storage_config.default_adfs_storage = "s3"
    mock_storage_config.get_storage_kind.return_value = "obs"

    adfs = [
        ("ETAD", "folder", "s3://bucket/etad/S1C_ETA_20260408/"),
        ("ETAD", "folder", "s3://bucket/etad/S1C_ETA_20260327/"),
        ("DEM", "file", "s3://bucket/dem.zarr"),
    ]

    result = build_adfs(mock_storage_config, adfs)

    assert [(adf.id, adf.path) for adf in result] == [
        ("ETAD_1", "s3://bucket/etad/S1C_ETA_20260327"),
        ("ETAD_2", "s3://bucket/etad/S1C_ETA_20260408"),
        ("DEM", "s3://bucket/dem.zarr"),
    ]


def test_expand_workflow_adfs():
    """The workflow steps map every ADF split by build_adfs, and keep the others"""
    adfs = [
        ("ETAD", "folder", "s3://bucket/etad/b/"),
        ("ETAD", "folder", "s3://bucket/etad/a/"),
        ("REFERENCE_DB", "ADF_REFDB", "s3://bucket/refdb"),
    ]
    steps = [
        WorkflowStep(name="Calibration.1", adfs={"ETAD": "ETAD", "REFERENCE_DB": "REFERENCE_DB"}),
        WorkflowStep(name="ReferenceGeometry.3", adfs={"REFERENCE_DB": "REFERENCE_DB"}),
        WorkflowStep(name="Other.4"),
    ]

    _expand_workflow_adfs(steps, adfs)

    assert steps[0].adfs == {"ETAD_1": "ETAD_1", "ETAD_2": "ETAD_2", "REFERENCE_DB": "REFERENCE_DB"}
    assert steps[1].adfs == {"REFERENCE_DB": "REFERENCE_DB"}
    assert steps[2].adfs is None


def test_build_adfs_edh_url_replaced_with_api_key(mock_store_params, monkeypatch):
    """EDH URL is rewritten to inject the API key and becomes a SecretStr."""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    edh_url = f"https://{DATA_EDH_DOMAIN}/copernicus-dem-30m/tile.tif"
    adfs = [("DEM", "file", edh_url)]

    _set_edh_api_key(monkeypatch, "my-secret-token")
    result = build_adfs(mock_storage_config, adfs)

    assert len(result) == 1
    path = result[0].path
    assert isinstance(path, SecretStr), "EDH path with injected API key must be a SecretStr"
    full_url = path.get_secret_value()
    assert "my-secret-token" in full_url
    assert DATA_EDH_DOMAIN not in full_url
    assert full_url == "https://edh:my-secret-token@api.earthdatahub.destine.eu/copernicus-dem-30m/tile.tif"


def test_build_adfs_edh_url_secret_hides_token(mock_store_params, monkeypatch):
    """The SecretStr representation must not expose the API key in plain text."""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    edh_url = f"https://{DATA_EDH_DOMAIN}/copernicus-dem-30m/tile.tif"
    adfs = [("DEM", "file", edh_url)]

    _set_edh_api_key(monkeypatch, "my-secret-token")
    result = build_adfs(mock_storage_config, adfs)

    path = result[0].path
    assert isinstance(path, SecretStr)
    assert "my-secret-token" not in str(path)
    assert "my-secret-token" not in repr(path)


def test_build_adfs_no_edh_key_url_unchanged(mock_store_params, monkeypatch):
    """EDH URL is left unchanged when no API key is provided."""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    edh_url = f"https://{DATA_EDH_DOMAIN}/copernicus-dem-30m/tile.tif"
    adfs = [("DEM", "file", edh_url)]

    _set_edh_api_key(monkeypatch, None)
    result = build_adfs(mock_storage_config, adfs)

    path = result[0].path
    assert not isinstance(path, SecretStr)
    assert path == edh_url


def test_build_adfs_non_edh_url_not_replaced(mock_store_params, monkeypatch):
    """A non-EDH https URL is not replaced even when an API key is provided."""
    mock_storage_config = MagicMock()
    mock_storage_config.get_store_params.return_value = mock_store_params
    mock_storage_config.default_adfs_storage = "s3"

    other_url = "https://some-other-service.example.com/data/file.tif"
    adfs = [("ADF1", "file", other_url)]

    _set_edh_api_key(monkeypatch, "my-secret-token")
    result = build_adfs(mock_storage_config, adfs)

    path = result[0].path
    assert not isinstance(path, SecretStr)
    assert path == other_url


# ----------------------------------------------------------------------

# build_output_products


@pytest.mark.parametrize("writer_mode", [None, "w-"])
def test_build_output_products_specific_storage(
    sample_unit,
    mock_dpr_process_in,
    mock_store_params,
    mocker,
    writer_mode,
):
    """
    Test output products with specific storage configuration in unit.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"

    if writer_mode is not None:
        sample_unit["output_products"][0]["writer_params"] = {"mode": writer_mode}

    # Provide mappings for BOTH output1 and output2
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="output2_type", collection_name="OUT_COLL"),
    ]

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")
    mocker.patch(
        "rs_workflows.payload_generator.uuid4",
        return_value="00000000-0000-0000-0000-000000000000",
    )

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(outputs) == 2
    assert outputs[0].id == "output1"
    assert outputs[0].engine == "s3_cache"
    assert outputs[0].path == "s3://out-bucket/test-owner/OUT_COLL/00000000-0000-0000-0000-000000000000"

    assert outputs[1].id == "output2"
    assert outputs[1].engine == "s3_cache"
    assert outputs[1].path == "s3://out-bucket/test-owner/OUT_COLL/00000000-0000-0000-0000-000000000000"

    assert outputs[0].dump()["writer_params"]["mode"] == (writer_mode or "w")
    assert outputs[1].dump()["writer_params"]["mode"] == "w"
    assert outputs[0].dump()["writer_params"]["storage_options"]["config_kwargs"] == CONFIG_KWARGS
    assert not hasattr(mock_store_params, "mode")

    mock_storage.get_storage_for_specific_product.assert_called_with("output2")  # last call


def _output_products_with_process_options(sample_unit, mock_dpr_process_in, mocker, kind, engines, **process_options):
    """Build the output products of the sample unit with the given task table engines and process options."""
    for output, engine in zip(sample_unit["output_products"], engines):
        output["engine"] = engine
    mock_dpr_process_in.env = FlowEnvArgs(owner_id="test-owner", process=FlowEnvProcess(**process_options))
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output3", product_type="out_type3", collection_name="OUT_COLL"),
    ]
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "store"
    mock_storage.get_storage_kind.return_value = kind
    if kind == "obs":
        mock_storage.get_store_params.return_value = StoreParams(s3_secret_alias="s3")
        mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")
    else:
        mock_storage.get_store_params.return_value = None
        mock_storage.get_disk_storage.return_value = {"path": "/mnt/shared/job"}
    return build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])


@pytest.mark.parametrize("kind", ["obs", "shared_disk"])
@pytest.mark.parametrize("write_engine", list(WriteEngine))
@pytest.mark.parametrize("task_table_engine", ["cpm_zarr", "fast_zarr"])
def test_build_output_products_write_engine(
    sample_unit,
    mock_dpr_process_in,
    mocker,
    kind,
    write_engine,
    task_table_engine,
):
    """The write_engine option replaces the engine of the zarr output products."""
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        kind,
        [task_table_engine] * 2,
        write_engine=write_engine,
        use_obstore=None,
    )
    assert [o.engine for o in outputs] == [write_engine.value] * 2
    assert [o.dump()["engine"] for o in outputs] == [write_engine.value] * 2
    # The other writer params are not changed, and use_obstore is not set
    assert all("use_obstore" not in o.dump()["writer_params"] for o in outputs)


@pytest.mark.parametrize("kind", ["obs", "shared_disk"])
@pytest.mark.parametrize("use_obstore", [True, False])
def test_build_output_products_use_obstore(sample_unit, mock_dpr_process_in, mocker, kind, use_obstore):
    """The use_obstore option is set in the writer_params of the zarr output products, with the write mode."""
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        kind,
        ["cpm_zarr", "fast_zarr"],
        use_obstore=use_obstore,
    )
    assert [o.engine for o in outputs] == ["cpm_zarr", "fast_zarr"]
    for output in outputs:
        writer_params = output.dump()["writer_params"]
        assert writer_params["use_obstore"] is use_obstore
        assert writer_params["mode"] == "w"


def test_build_output_products_use_obstore_overrides_the_task_table(sample_unit, mock_dpr_process_in, mocker):
    """The use_obstore option has priority over the writer_params of the task table."""
    sample_unit["output_products"][0]["writer_params"] = {"use_obstore": True, "mode": "w-"}
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        "obs",
        ["cpm_zarr"] * 2,
        use_obstore=False,
    )
    assert outputs[0].dump()["writer_params"]["use_obstore"] is False
    assert outputs[0].dump()["writer_params"]["mode"] == "w-"


@pytest.mark.parametrize("kind", ["obs", "shared_disk"])
def test_build_output_products_process_options_ignored_by_other_writers(
    sample_unit,
    mock_dpr_process_in,
    mocker,
    kind,
):
    """Output products that don't use a zarr writer keep their engine and writer_params."""
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        kind,
        ["s3_cache", "cpm_zarr"],
        write_engine=WriteEngine.FAST_ZARR,
        use_obstore=True,
    )
    assert [o.engine for o in outputs] == ["s3_cache", "fast_zarr"]
    assert "use_obstore" not in outputs[0].dump()["writer_params"]
    assert outputs[1].dump()["writer_params"]["use_obstore"] is True


@pytest.mark.parametrize("write_engine", [None, WriteEngine.FAST_ZARR])
def test_build_output_products_zarr_extension(sample_unit, mock_dpr_process_in, mocker, write_engine):
    """
    The S3 paths of the zarr file outputs end with .zarr, as EOPF checks that a file output can be written by its
    engine from its extension. The zarr folder outputs and the outputs of the other writers have no extension.
    """
    mocker.patch("rs_workflows.payload_generator.uuid4", return_value="00000000-0000-0000-0000-000000000000")
    sample_unit["output_products"].append({"name": "output3", "engine": "cpm_zarr", "type": "folder"})
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        "obs",
        ["s3_cache", "cpm_zarr", "cpm_zarr"],
        write_engine=write_engine,
    )
    prefix = "s3://out-bucket/test-owner/OUT_COLL/00000000-0000-0000-0000-000000000000"
    assert [o.path for o in outputs] == [prefix, f"{prefix}.zarr", prefix]


def test_build_output_products_disk_zarr_extension(sample_unit, mock_dpr_process_in, mocker):
    """
    The shared disk paths of the zarr file outputs end with .zarr too, as for the intermediate cslcs output of the
    S1 ARD GSL pipeline: "Engine cpm_zarr is not able to write /mnt/share/ads-01/<uuid>".
    """
    sample_unit["output_products"].append({"name": "output3", "engine": "cpm_zarr", "type": "folder"})
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        "shared_disk",
        ["s3_cache", "cpm_zarr", "cpm_zarr"],
    )
    prefix = "/mnt/shared/job"
    assert [o.path for o in outputs] == [f"{prefix}/output1", f"{prefix}/output2.zarr", f"{prefix}/output3"]


@pytest.mark.parametrize(
    "product_type,expected",
    [
        ("S01SIWCSL", "IW"),
        ("S01SEWGSL", "EW"),
        ("S01SSMNRB", "SM"),
        ("S01SWVSLC", "WV"),
        ("S03OLCEFR", None),
        ("S01SIMREF", None),
        ("S01SIWCSLX", None),
        ("*", None),
    ],
)
def test_get_instrument_mode(product_type, expected):
    """The instrument mode of a Sentinel-1 SAR product type is given by its sensor mode (characters 5 and 6)."""
    assert get_instrument_mode(product_type) == expected


@pytest.mark.parametrize("instrument_mode", [None, "IW", InstrumentMode.EW, "SM"])
def test_select_generated_products(instrument_mode):
    """The products whose product type is of another instrument mode than the processed one are not selected."""
    others = [
        FlowGeneratedProduct(name="all", product_type="*", collection_name="all_collection"),
        FlowGeneratedProduct(name="S03OLCEFR", product_type="S03OLCEFR"),
    ]
    by_mode = {
        mode: FlowGeneratedProduct(
            name="cslcs",
            product_type=f"S01S{mode}CSL",
            collection_name=f"s01s{mode.lower()}csl",
        )
        for mode in ("IW", "EW", "SM")
    }
    products = [*by_mode.values(), *others]
    selected = select_generated_products(products, instrument_mode)
    if instrument_mode:
        assert selected == [by_mode[InstrumentMode(instrument_mode).value], *others]
    else:
        assert selected == products


@pytest.mark.parametrize("instrument_mode", ["IW", "EW", "SM"])
def test_build_output_products_of_the_instrument_mode(sample_unit, mock_dpr_process_in, mocker, instrument_mode):
    """An output is written in the collection of the mapping for the instrument mode of the processing."""
    mocker.patch("rs_workflows.payload_generator.uuid4", return_value="00000000-0000-0000-0000-000000000000")
    sample_unit["output_products"] = [{"name": "cslcs", "engine": "cpm_zarr", "type": "file"}]
    mock_dpr_process_in.instrument_mode = instrument_mode
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(
            name="cslcs",
            product_type=f"S01S{mode}CSL",
            collection_name=f"s01s{mode.lower()}csl",
        )
        for mode in ("IW", "EW", "SM")
    ]
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "store"
    mock_storage.get_storage_kind.return_value = "obs"
    mock_storage.get_store_params.return_value = StoreParams(s3_secret_alias="s3")
    find_bucket = mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    collection = f"s01s{instrument_mode.lower()}csl"
    assert [o.path for o in outputs] == [
        f"s3://out-bucket/test-owner/{collection}/00000000-0000-0000-0000-000000000000.zarr",
    ]
    find_bucket.assert_called_once_with([], "test-owner", collection, f"S01S{instrument_mode}CSL")


@pytest.mark.parametrize("kind", ["obs", "shared_disk"])
def test_build_output_products_process_options_defaults(sample_unit, mock_dpr_process_in, mocker, kind):
    """With the default process options, the engine of the task table is kept and use_obstore is enabled."""
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        kind,
        ["cpm_zarr", "fast_zarr"],
    )
    assert [o.engine for o in outputs] == ["cpm_zarr", "fast_zarr"]
    assert all(o.dump()["writer_params"]["use_obstore"] is True for o in outputs)


@pytest.mark.parametrize("kind", ["obs", "shared_disk"])
def test_build_output_products_process_options_not_set(sample_unit, mock_dpr_process_in, mocker, kind):
    """Without use_obstore, the engine of the task table is kept and use_obstore is not in the payload."""
    outputs = _output_products_with_process_options(
        sample_unit,
        mock_dpr_process_in,
        mocker,
        kind,
        ["cpm_zarr", "fast_zarr"],
        use_obstore=None,
    )
    assert [o.engine for o in outputs] == ["cpm_zarr", "fast_zarr"]
    assert all("use_obstore" not in o.dump()["writer_params"] for o in outputs)


def test_build_output_products_fallback_unit(
    sample_unit,
    mock_dpr_process_in,
    mock_store_params,
    mocker,
):
    """
    Test output products with fallback on unit.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    mock_storage.get_storage_for_unit_section.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="output2_type", collection_name="OUT_COLL"),
    ]
    mock_dpr_process_in.unit = True
    mock_dpr_process_in.pipeline = False

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="s3://out/bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(outputs) == 2
    assert outputs[0].engine == "s3_cache"
    assert outputs[1].engine == "s3_cache"


def test_build_output_products_fallback_pipeline(
    sample_unit,
    mock_dpr_process_in,
    mock_store_params,
    mocker,
):
    """
    Test output products with fallback on pipeline.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    mock_storage.get_storage_for_pipeline_section.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="output2_type", collection_name="OUT_COLL"),
    ]
    mock_dpr_process_in.unit = False
    mock_dpr_process_in.pipeline = True

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="s3://out/bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(outputs) == 2
    assert outputs[0].engine == "s3_cache"
    assert outputs[1].engine == "s3_cache"


def test_build_output_products_error_no_storage(
    sample_unit,
    mock_dpr_process_in,
):
    """
    Test RuntimeError when no storage configuration is found for output products.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = None
    mock_storage.get_storage_for_unit_section.return_value = None
    mock_storage.get_storage_for_pipeline_section.return_value = None

    # Even with two mappings, error is raised if no storage config
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="output2_type", collection_name="OUT_COLL"),
    ]
    mock_dpr_process_in.unit = False
    mock_dpr_process_in.pipeline = False

    with pytest.raises(RuntimeError, match="Couldn't find any storage configuration for output product"):
        build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])


@pytest.mark.parametrize("mandatory", [True, None, 0, "false"])
def test_build_output_products_missing_relation_raises(
    sample_unit,
    mock_dpr_process_in,
    mock_store_params,
    mocker,
    mandatory,
):
    """
    Test that build_output_products raises an error if an output product
    defined in the unit is missing from dpr_process_in.generated_product_to_collection_identifier.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"
    if mandatory is not None:
        sample_unit["output_products"][1]["mandatory"] = mandatory
    else:
        sample_unit["output_products"][1].pop("mandatory", None)

    # sample_unit has "output1" and "output2"
    # We provide only "output1" in generated_product_to_collection_identifier, so "output2" should trigger the error
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
    ]

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")
    mocker.patch(
        "rs_workflows.payload_generator.uuid4",
        return_value="00000000-0000-0000-0000-000000000000",
    )

    # This should raise RuntimeError with the proposed change
    with pytest.raises(
        RuntimeError,
        match="Missing mapping in generated_product_to_collection_identifier for task table entry 'output2'",
    ):
        build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])


@pytest.mark.parametrize("selected", [False, True])
def test_build_output_products_optional_mapping(sample_unit, mock_dpr_process_in, mock_store_params, mocker, selected):
    """Optional outputs are written only when a collection mapping is supplied."""
    sample_unit["output_products"][1]["mandatory"] = False
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="output1_type", collection_name="OUT_COLL"),
    ]
    if selected:
        mock_dpr_process_in.generated_product_to_collection_identifier.append(
            FlowGeneratedProduct(name="output2", product_type="output2_type", collection_name="OUT_COLL"),
        )
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"
    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert [output.id for output in outputs] == (["output1", "output2"] if selected else ["output1"])
    assert mock_storage.get_storage_for_specific_product.call_count == len(outputs)


def test_build_output_products_all_optional_outputs_unselected(mock_dpr_process_in, mocker):
    """Unselected optional outputs are logged and skipped before storage resolution."""
    unit = {"output_products": [{"name": "optional_output", "mandatory": False}]}
    mock_dpr_process_in.generated_product_to_collection_identifier = []
    storage = MagicMock()
    logger = mocker.patch("rs_workflows.payload_generator.get_logger").return_value

    outputs = build_output_products(unit, mock_dpr_process_in, storage, "test-owner", [])

    assert not outputs
    assert not storage.mock_calls
    logger.info.assert_any_call("Skipping optional output without collection mapping: optional_output")


def test_build_output_products_extra_mapping_is_ignored(sample_unit, mock_dpr_process_in, mock_store_params, mocker):
    """
    Extra items in generated_product_to_collection_identifier
    must NOT raise an error and should be ignored.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="type1", collection_name="COLL"),
        FlowGeneratedProduct(name="output2", product_type="type2", collection_name="COLL"),
        FlowGeneratedProduct(name="UNKNOWN", product_type="type", collection_name="COLL"),  # extra
    ]

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")
    mocker.patch(
        "rs_workflows.payload_generator.uuid4",
        return_value="00000000-0000-0000-0000-000000000000",
    )

    result = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(result) == 2
    assert {r.id for r in result} == {"output1", "output2"}


def test_build_output_products_wildcard_collection_raises(sample_unit, mock_dpr_process_in):
    """
    Test that build_output_products raises an error if the resolved output_collection is '*'.
    """
    # Ensure "output1" is in dpr_process_in and its collection_name resolves to '*'
    # In build_output_products: output_collection = output_product.collection_name if ... else product_type
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="*"),
    ]
    # We also need to mock output2 in the unit to not trigger the "missing relation" error at the end,
    # OR we provide both. But output1 is enough to trigger the '*' error first.

    # Mock output2 to satisfy the final check if we reach it (but we shouldn't)
    mock_dpr_process_in.generated_product_to_collection_identifier.append(
        FlowGeneratedProduct(name="output2", product_type="type2", collection_name="COLL2"),
    )

    with pytest.raises(RuntimeError, match="cannot be '\\*' if the collection name is not specified"):
        build_output_products(sample_unit, mock_dpr_process_in, MagicMock(), "test-owner", [])


def test_build_output_products_ignores_extra_generated_products(mock_dpr_process_in, mock_store_params, mocker):
    """
    Task table contains a single required output (S01SARRAW).
    generated_product_to_collection_identifier contains that entry + extras per RSPY-1039

    Expected:
    - No error is raised
    - Only S01SARRAW is processed
    - Extra entries are ignored
    """

    unit = {
        "output_products": [
            {
                "name": "S01SARRAW",
                "engine": "s3_cache",
                "type": "file",
                "final_product": True,
            },
        ],
    }

    # --- Mapping parameter (flow input) ---
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="S01SARRAW", product_type="*", collection_name="s01sarraw"),
        FlowGeneratedProduct(name="S01GPSRAW", product_type="*", collection_name="s01gpsraw"),
        FlowGeneratedProduct(name="S01HKMRAW", product_type="*", collection_name="s01hkmraw"),
        FlowGeneratedProduct(name="S01AISRAW", product_type="*", collection_name="s01aisraw"),
    ]

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "S3"
    mock_storage.get_store_params.return_value = mock_store_params
    mock_storage.get_storage_kind.return_value = "obs"

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket", return_value="out-bucket")
    mocker.patch(
        "rs_workflows.payload_generator.uuid4",
        return_value="00000000-0000-0000-0000-000000000000",
    )

    result = build_output_products(unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(result) == 1
    assert result[0].id == "S01SARRAW"
    assert "s01sarraw" in result[0].path  # ensures correct collection used


# ----------------------------------------------------------------------

# shared_disk / local_disk paths


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_input_products_disk_store_params_cleared(sample_unit, kind, mocker):
    """
    For shared_disk and local_disk input products the reader_params must be None (disk
    storages don't use S3 credentials)
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "/mnt/shared/path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None  # disk storages have no StoreParams
    mock_storage.get_disk_storage.return_value = {
        "path": "/mnt/shared/job-uuid",
        "autoclean": False,
    }

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    inp = inputs[0]
    assert inp.id == "S1CADUS"
    assert inp.path == "/mnt/shared/path/to/item"  # path comes from STAC, not from disk_config
    assert inp.reader_params is None  # cleared for disk storages


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_input_products_disk_no_disk_config(sample_unit, kind, mocker):
    """
    When get_disk_storage returns None for a disk kind storage, reader_params should still be None.
    """
    mocker.patch(
        "rs_workflows.payload_generator.resolve_stac_input_path",
        return_value=(None, "/mnt/shared/path/to/item"),
    )

    mock_dpr = MagicMock()
    mock_dpr.input_products = [FlowInputProduct(name="S1CADUS", item_id="item_id", collection_name="coll_id")]

    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = None  # no disk config entry

    inputs = build_input_products(sample_unit, mock_dpr, mock_storage, MagicMock())

    assert len(inputs) == 1
    inp = inputs[0]
    assert inp.reader_params is None


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_output_products_disk_uses_disk_path(
    sample_unit,
    mock_dpr_process_in,
    kind,
    mocker,
):
    """
    For shared_disk and local_disk output products path must come from disk_config["path"],
    not from a bucket lookup; writer_params must include write mode.
    """
    disk_path = "/mnt/shared/job-uuid"
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = {
        "path": disk_path,
        "autoclean": True,
    }

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL2"),
    ]

    mock_find_bucket = mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    mock_find_bucket.assert_not_called()  # disk path → no S3 bucket resolution

    assert len(outputs) == 2
    # One path per output in the folder of the run
    assert [out.path for out in outputs] == [f"{disk_path}/output1", f"{disk_path}/output2"]
    for out in outputs:
        assert out.dump()["writer_params"] == {"mode": "w"}
        assert out.autoclean is True


@pytest.mark.parametrize("final_product", [None, True])
def test_build_output_products_pipeline_internal_not_final(sample_unit, mock_dpr_process_in, final_product):
    """
    By default, an intermediate output of a pipeline (origin pipeline_internal) is not published in the catalog,
    even if the task table doesn't set final_product to false for it (e.g. cslcs of the S1 ARD pipelines producing
    GSL). It is published only if the task table explicitly sets final_product to true for it.
    """
    sample_unit["output_products"][0]["origin"] = "pipeline_internal"
    if final_product is not None:
        sample_unit["output_products"][0]["final_product"] = final_product
    sample_unit["output_products"][1]["origin"] = "pipeline_output"
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = "shared_disk"
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = {"path": "/mnt/shared/job-uuid", "autoclean": True}
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL2"),
    ]

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert [(out.id, out.final_product) for out in outputs] == [("output1", bool(final_product)), ("output2", True)]


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_output_products_disk_autoclean_false(
    sample_unit,
    mock_dpr_process_in,
    kind,
    mocker,
):
    """
    When autoclean is False in disk_config the OutputProduct must reflect that.
    This is in case for shared_disk (it seems that the local_disk may be discarded in future,
    according to our internal discussions)
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = {
        "path": "/mnt/shared/job-uuid",
        "autoclean": False,
    }

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL2"),
    ]

    mocker.patch("rs_workflows.payload_generator.find_s3_output_bucket")

    outputs = build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])

    assert len(outputs) == 2
    for out in outputs:
        assert out.autoclean is False


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_output_products_disk_missing_path_raises(
    sample_unit,
    mock_dpr_process_in,
    kind,
):
    """
    When the disk_config entry exists but contains no 'path' key,
    a RuntimeError must be raised explaining which storage and product are affected.
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = {
        # 'path' key is intentionally absent
        "autoclean": False,
    }

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL2"),
    ]

    with pytest.raises(RuntimeError, match="has no storage path configured"):
        build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])


@pytest.mark.parametrize("kind", ["shared_disk", "local_disk"])
def test_build_output_products_disk_no_disk_config_raises(
    sample_unit,
    mock_dpr_process_in,
    kind,
):
    """
    When get_disk_storage returns None for a disk kind storage,
    a RuntimeError must be raised (the processor has nowhere to write).
    """
    mock_storage = MagicMock()
    mock_storage.get_storage_for_specific_product.return_value = "my_disk"
    mock_storage.get_storage_kind.return_value = kind
    mock_storage.get_store_params.return_value = None
    mock_storage.get_disk_storage.return_value = None  # no disk config at all

    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output1", product_type="out_type", collection_name="OUT_COLL"),
        FlowGeneratedProduct(name="output2", product_type="out_type2", collection_name="OUT_COLL2"),
    ]

    with pytest.raises(RuntimeError, match="has no storage path configured"):
        build_output_products(sample_unit, mock_dpr_process_in, mock_storage, "test-owner", [])


@pytest.mark.parametrize("snapshot", [False, True])
def test_s3_workflow_payload_matches_individual_processing_units(snapshot, mock_dpr_process_in):
    """Generate concrete CADU/APID links without relying on a local task table."""
    names = ["CADUProcessing", "APIDFiltering", "GranuleFormatting"]
    tasktable = {
        "units": [
            {
                "name": name,
                "module": f"l0.{name}",
                "processing_unit": f"{name}Unit",
                "active": name != "GranuleFormatting",
                "input_adfs": [],
                "input_products": [
                    {"name": product, "mandatory": True}
                    for product in (["S3ACADUS"] if i == 0 else ["olci", "slstr", "sral"])
                ],
                "output_products": [{"name": "output_folder", "mandatory": True}] if i == 1 else [],
            }
            for i, name in enumerate(names)
        ],
        "io": {
            "input": [{"name": "S3ACADUS", "mandatory": True, "regex": "CADUs"}],
            "output": [
                {
                    "name": "output_folder",
                    "regex": ".*",
                    "final_product": False,
                    "engine": "cpm_zarr",
                    "type": "folder",
                    "reopen_params": {"chunks": None},
                },
            ],
        },
        "pipelines": [
            {
                "name": "s3_l0_cadu_apid",
                "parameters": {"cadu_chunk_size": {"olci": 10000}, "isp_chunk_size": {"S03OLC_IG": 10000}},
                "steps": [
                    {
                        "step_id": i + 1,
                        "unit_name": name,
                        "input_products": (
                            {"S3ACADUS": "pipeline_input"}
                            if i == 0
                            else {product: f"CADUProcessing.1.{product}" for product in ("olci", "slstr", "sral")}
                        ),
                        "output_products": {"output_folder": "pipeline_internal"} if i == 1 and snapshot else {},
                    }
                    for i, name in enumerate(names)
                ],
            },
        ],
    }
    units = build_unit_list(tasktable, pipeline="s3_l0_cadu_apid")
    steps = [build_workflow_step(unit, selected_output_names=set()) for unit in units]
    assert [step.name for step in steps] == [f"{name}.{i + 1}" for i, name in enumerate(names)]
    assert steps[0].inputs == {"CADUs": "S3ACADUS"}
    assert steps[1].inputs == {product: f"CADUProcessing.1.{product}" for product in ("olci", "slstr", "sral")}
    assert steps[1].outputs == ({".*": "output_folder"} if snapshot else None)
    assert steps[2].active is False
    for step in steps:
        assert step.parameters["isp_chunk_size"] == {"S03OLC_IG": 10000}

    storage = MagicMock()
    storage.get_storage_for_pipeline_section.return_value = "snapshots"
    storage.get_storage_kind.return_value = "shared_disk"
    storage.get_disk_storage.return_value = {"path": "/shared/run", "autoclean": False}
    mock_dpr_process_in.generated_product_to_collection_identifier = []
    outputs = build_output_products(units[1], mock_dpr_process_in, storage, "test-owner", [])
    if snapshot:
        assert [(out.id, out.path, out.final_product, out.autoclean) for out in outputs] == [
            ("output_folder", "/shared/run/output_folder", False, False),
        ]
        assert outputs[0].model_dump(exclude_none=True)["reopen_params"] == {"chunks": None}
        storage.get_storage_kind.return_value = "obs"
        with pytest.raises(RuntimeError, match="requires a pipeline_internal shared_disk storage"):
            build_output_products(units[1], mock_dpr_process_in, storage, "test-owner", [])
    else:
        assert not outputs
        storage.get_storage_for_pipeline_section.assert_not_called()


def test_output_lineage_with_in_memory_regex_steps():
    """A final output inherits session and auxiliary inputs through unwritten steps."""
    payload = PayloadSchema(
        io=IOConfig(
            input_products=[InputProduct(id="cadus", path="s3://bucket/input", engine="cadu")],
            output_products=[OutputProduct(id="final", path="s3://bucket/output", engine="cpm_zarr")],
            adfs=[AdfConfig(id="orbit", path="s3://bucket/orbit")],
        ),
        workflow=[
            WorkflowStep(name="CADUProcessing.1", inputs={"CADUs": "cadus"}),
            WorkflowStep(
                name="MetadataProcessing.2",
                inputs={".*": "CADUProcessing.1..*"},
                adfs={"osf": "orbit"},
            ),
            WorkflowStep(
                name="MergeAndConsolidation.3",
                inputs={".*": "MetadataProcessing.2..*"},
                outputs={"^S03.*": "final"},
            ),
        ],
    )
    assert build_output_lineage(payload) == {"final": {"cadus", "orbit"}}


def test_pipeline_store_input_uses_shared_writer_id_and_preserves_lineage():
    """CPM reopens a shared writer's output ID under an exact downstream product key."""
    tasktable: dict[str, Any] = {
        "units": [
            {
                "name": "First",
                "module": "pkg.first",
                "input_products": [{"name": "cadus", "mandatory": True}],
                "output_products": [{"name": "snapshot", "mandatory": True, "final_product": False}],
            },
            {
                "name": "Last",
                "module": "pkg.last",
                "input_products": [{"name": "products", "mandatory": True, "regex": ".*"}],
                "output_products": [{"name": "final", "mandatory": True}],
            },
        ],
        "io": {
            "input": [{"name": "cadus", "engine": "cadu"}],
            "output": [{"name": name, "engine": "cpm_zarr"} for name in ("snapshot", "final")],
        },
        "pipelines": [
            {
                "name": "shared",
                "steps": [
                    {
                        "unit_name": "First",
                        "step_id": 1,
                        "input_products": {"cadus": "pipeline_input"},
                        "output_products": {"snapshot": "pipeline_internal"},
                    },
                    {
                        "unit_name": "Last",
                        "step_id": 2,
                        "input_products": {"products": "pipeline_store.snapshot.olci_efr_g_1_last"},
                        "output_products": {"final": "pipeline_output"},
                    },
                ],
            },
        ],
    }

    workflow = [build_workflow_step(unit, {"final"}) for unit in build_unit_list(tasktable, pipeline="shared")]
    assert workflow[0].outputs == {"snapshot": "snapshot"}
    assert workflow[1].inputs == {"olci_efr_g_1_last": "snapshot"}
    payload = PayloadSchema(
        workflow=workflow,
        io=IOConfig(
            input_products=[InputProduct(id="cadus", path="s3://bucket/input", engine="cadu")],
            output_products=[
                OutputProduct(id="snapshot", path="/shared/snapshot", engine="cpm_zarr", final_product=False),
                OutputProduct(id="final", path="s3://bucket/output", engine="cpm_zarr"),
            ],
        ),
    )
    assert build_output_lineage(payload) == {"final": {"cadus"}}

    tasktable["pipelines"][0]["steps"][1]["input_products"]["products"] = "pipeline_store.missing.olci"
    with pytest.raises(TaskTableError, match="exactly one earlier internal output"):
        build_unit_list(tasktable, pipeline="shared")


def test_output_lineage_with_shared_workflow_output_folder():
    """Only the terminal writer determines final lineage for a shared folder."""
    payload = PayloadSchema(
        io=IOConfig(
            input_products=[InputProduct(id="cadus", path="/input", engine="cadu")],
            output_products=[OutputProduct(id="output_folder", path="/output", engine="cpm_zarr")],
            adfs=[AdfConfig(id="orbit", path="/orbit")],
        ),
        workflow=[
            WorkflowStep(name="CADUProcessing", inputs={"CADUs": "cadus"}),
            WorkflowStep(name="APIDFiltering", inputs={".*": "CADUProcessing.*"}, outputs={".*": "output_folder"}),
            WorkflowStep(name="Inactive", active=False, inputs={".*": "missing.*"}, outputs={".*": "output_folder"}),
            WorkflowStep(
                name="MergeAndConsolidation",
                inputs={".*": "APIDFiltering.*"},
                adfs={"osf": "orbit"},
                outputs={"^(?!cache).*": "output_folder"},
            ),
        ],
    )
    assert build_output_lineage(payload) == {"output_folder": {"cadus", "orbit"}}
    assert payload.workflow is not None
    payload.workflow.append(WorkflowStep(name="Unrelated", inputs={"CADUs": "cadus"}, outputs={".*": "output_folder"}))
    with pytest.raises(ValueError, match="exactly one workflow producer"):
        build_output_lineage(payload)


def test_shared_folder_becomes_final_when_terminal_step_writes_it(mocker, flow_env, mock_dpr_process_in):
    """Intermediate output metadata must not prevent publication of the final folder."""
    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="output_folder", product_type="*", collection_name="output"),
    ]
    mocker.patch("rs_workflows.payload_generator.build_adfs", return_value=[])
    mocker.patch(
        "rs_workflows.payload_generator.get_io",
        side_effect=[
            ([], [OutputProduct(id="output_folder", path="/output", engine="cpm_zarr", final_product=False)]),
            ([], [OutputProduct(id="output_folder", path="/output", engine="cpm_zarr", final_product=True)]),
        ],
    )
    payload = build_payload(
        flow_env,
        [{"name": "first", "module": "pkg.unit"}, {"name": "last", "module": "pkg.unit"}],
        [],
        mock_dpr_process_in,
        MagicMock(job_identifier=uuid4()),
        [],
    )
    assert payload.io is not None
    assert len(payload.io.output_products) == 1
    assert payload.io.output_products[0].final_product is True


def test_build_payload_excludes_io_from_disabled_processing_units(mocker, flow_env, mock_dpr_process_in):
    """Disabled final processors must not create phantom final outputs for lineage."""
    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    mock_dpr_process_in.generated_product_to_collection_identifier = [
        FlowGeneratedProduct(name="S03DORDOP", product_type="S03DORDOP"),
    ]
    mocker.patch("rs_workflows.payload_generator.build_adfs", return_value=[])
    get_io_mock = mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    active = {"name": "CADUProcessing", "module": "l0.cadu_processing.cadu_processing_unit"}
    inactive = {
        "name": "MergeAndConsolidation",
        "module": "l0.s3.merge_and_consolidation_unit",
        "active": False,
        "output_products": [{"name": "S03DORDOP", "mandatory": True}],
    }
    payload = build_payload(
        flow_env,
        [active, inactive],
        [],
        mock_dpr_process_in,
        MagicMock(job_identifier=uuid4()),
        [],
    )
    get_io_mock.assert_called_once()
    assert get_io_mock.call_args.args[0] is active
    assert payload.io is not None
    assert payload.workflow is not None
    assert payload.io.output_products == []
    assert len(payload.workflow) == 2
    workflow = payload.workflow or []
    assert workflow[1].active is False
    assert not build_output_lineage(payload)


def test_temporary_path_uses_one_shared_disk_directory_per_run(mocker, flow_env, mock_dpr_process_in):
    """Opted-in active steps share a fresh per-run path without modifying the task table."""
    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    mocker.patch("rs_workflows.payload_generator.build_adfs", return_value=[])
    config = json.loads((Path(__file__).parent.parent / "config/storage_configuration.json").read_text())
    parameters = {"temporary_path": "./tmp", "batch_size": 5}
    units: list[dict] = [
        {"name": "first", "module": "pkg.unit", "parameters": parameters},
        {"name": "second", "module": "pkg.unit", "parameters": {"temporary_path": "/local/scratch"}},
        {"name": "unconfigured", "module": "pkg.unit", "parameters": {"batch_size": 5}},
        {"name": "inactive", "module": "pkg.unit", "active": False, "parameters": parameters},
    ]
    paths = []
    for _ in range(2):
        payload = build_payload(
            flow_env,
            units,
            [],
            mock_dpr_process_in,
            StorageConfig({}, data=config, job_identifier=UUID("00000000-0000-4000-8000-000000000001")),
            [],
        )
        first, second, unconfigured, inactive = payload.dump()["workflow"]
        path = Path(first["parameters"]["temporary_path"])
        assert path.parent == Path("/mnt/share/cs-01/00000000-0000-4000-8000-000000000001/workflow-temporary")
        assert UUID(path.name).version == 4
        assert payload.autoclean_workflow_temporary_paths == [str(path)]
        assert "autoclean_workflow_temporary_paths" not in payload.dump()
        assert first["parameters"]["batch_size"] == 5
        assert second["parameters"]["temporary_path"] == str(path)
        assert unconfigured["parameters"] == {"batch_size": 5}
        assert inactive["parameters"] == {"temporary_path": "./tmp", "batch_size": 5}
        paths.append(path)
    assert paths[0] != paths[1]
    assert parameters == {"temporary_path": "./tmp", "batch_size": 5}


def test_temporary_path_is_retained_when_autoclean_is_disabled(mocker, flow_env, mock_dpr_process_in):
    """Scratch on a storage configured for retention is not added to the cleanup list."""
    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    mocker.patch("rs_workflows.payload_generator.build_adfs", return_value=[])
    config = json.loads((Path(__file__).parent.parent / "config/storage_configuration.json").read_text())
    config["storage_configuration"][2]["autoclean"] = False
    payload = build_payload(
        flow_env,
        [{"name": "first", "module": "pkg.unit", "parameters": {"temporary_path": "./tmp"}}],
        [],
        mock_dpr_process_in,
        StorageConfig({}, data=config),
        [],
    )
    workflow = payload.workflow
    assert workflow is not None
    step = next(iter(workflow))
    parameters = step.parameters
    assert parameters is not None
    assert parameters["temporary_path"]
    assert payload.autoclean_workflow_temporary_paths == []


@pytest.mark.parametrize("storage_kind", [None, "local_disk", "obs"])
def test_temporary_path_requires_shared_disk(mocker, flow_env, mock_dpr_process_in, storage_kind):
    """Do not leave an opted-in step pointing to a worker-local or non-disk path."""
    mock_dpr_process_in.processor_name = "TEST_PROCESSOR"
    storage = MagicMock(spec=StorageConfig)
    storage.get_storage_for_pipeline_section.return_value = "scratch" if storage_kind else None
    storage.get_storage_kind.return_value = storage_kind
    get_io_mock = mocker.patch("rs_workflows.payload_generator.get_io")
    unit = {"name": "extract", "module": "pkg.unit", "parameters": {"temporary_path": "./tmp"}}
    with pytest.raises(RuntimeError, match=r"Step 'extract'.*requires an absolute shared_disk path"):
        build_payload(flow_env, [unit], [], mock_dpr_process_in, storage, [])
    get_io_mock.assert_not_called()


@pytest.mark.parametrize("reverse_units", [False, True])
@pytest.mark.parametrize("explicit_override", [False, True])
def test_legacy_s3_chunk_parameters_are_shared_even_from_disabled_units(
    mocker,
    flow_env,
    mock_dpr_process_in,
    explicit_override,
    reverse_units,
):
    """Old task tables may carry ISP chunks only on a disabled merge PU."""
    mock_dpr_process_in.processor_name = DprProcessor.S3L0
    mock_dpr_process_in.generated_product_to_collection_identifier = []
    get_io_mock = mocker.patch("rs_workflows.payload_generator.get_io", return_value=([], []))
    mocker.patch("rs_workflows.payload_generator.build_adfs", return_value=[])
    units: list[dict[str, Any]] = [
        {
            "name": "CADUProcessing.1",
            "module": "l0.cadu_processing.cadu_processing_unit",
            "parameters": {"cadu_chunk_size": {"olci": 10000}, "mission": "S3"},
        },
        {"name": "APIDFiltering.2", "module": "l0.s3.apid_filtering_unit"},
        {"name": "SpecificSorting.5", "module": "l0.s3.specific_sorting_unit"},
        {
            "name": "MergeAndConsolidation.10",
            "module": "l0.s3.merge_and_consolidation_unit",
            "active": False,
            "parameters": {"isp_chunk_size": {"S03OLC_IG": 10000}},
        },
    ]
    if explicit_override:
        # The modern table has already supplied common defaults to the first PU.
        units[0]["parameters"]["isp_chunk_size"] = {"S03OLC_IG": 10000}
        units[1]["parameters"] = {"isp_chunk_size": {"S03OLC_IG": 20000}}
    original_cadu = units[0]
    if reverse_units:
        units.reverse()
    payload = build_payload(flow_env, units, [], mock_dpr_process_in, MagicMock(job_identifier=uuid4()), [])
    assert get_io_mock.call_count == 3
    assert payload.workflow is not None
    workflow = payload.workflow or []
    by_name = {step.name: step for step in workflow}
    parameters = {name: cast(dict[str, Any], step.parameters) for name, step in by_name.items()}
    for name in ("CADUProcessing.1", "SpecificSorting.5", "MergeAndConsolidation.10"):
        assert parameters[name]["cadu_chunk_size"] == {"olci": 10000}
        assert parameters[name]["isp_chunk_size"] == {"S03OLC_IG": 10000}
    assert parameters["CADUProcessing.1"]["mission"] == "S3"
    expected_apid_chunk = 20000 if explicit_override else 10000
    assert parameters["APIDFiltering.2"]["isp_chunk_size"] == {"S03OLC_IG": expected_apid_chunk}
    parameters["CADUProcessing.1"]["cadu_chunk_size"]["olci"] = 1
    assert parameters["SpecificSorting.5"]["cadu_chunk_size"]["olci"] == 10000
    assert original_cadu["parameters"]["cadu_chunk_size"]["olci"] == 10000


@pytest.mark.parametrize("source_name", ["CADUProcessing", "CADUProcessing.1"])
def test_lineage_with_explicit_unwritten_cadu_outputs(source_name):
    """APID filtering may consume CADU's memory outputs without writing CADU products."""
    payload = PayloadSchema(
        io=IOConfig(
            input_products=[InputProduct(id="S3ACADUS", path="s3://bucket/session", engine="cadu")],
            output_products=[OutputProduct(id="output_folder", path="s3://bucket/out", engine="cpm_zarr")],
            adfs=[AdfConfig(id="osf", path="/orbit")],
        ),
        workflow=[
            WorkflowStep(name=source_name, inputs={"CADUs": "S3ACADUS"}, adfs={"osf": "osf"}),
            WorkflowStep(
                name="APIDFiltering.2",
                inputs={name: f"{source_name}.{name}" for name in ("olci", "slstr", "sral")},
                outputs={".*": "output_folder"},
            ),
        ],
    )
    assert build_output_lineage(payload) == {"output_folder": {"S3ACADUS", "osf"}}
    assert payload.workflow is not None
    workflow = payload.workflow or []
    workflow[1].inputs = {"olci": "MissingUnit.olci"}
    with pytest.raises(ValueError, match="does not reference a payload input or a workflow output"):
        build_output_lineage(payload)
