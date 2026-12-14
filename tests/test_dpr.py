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

"""Test rs-client-libraries dpr functions"""

import asyncio
import getpass
import re
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
import responses
import yaml
from prefect import flow
from starlette import status

import rs_workflows.utils.dpr as dpr_module
from rs_client.ogcapi.dpr_client import ClusterInfo, DprClient, DprProcessor
from rs_client.rs_client import RsClient
from rs_workflows.dpr_flow import clean_owned_temporary_paths, run_processor
from rs_workflows.flow_utils import FlowEnvArgs
from rs_workflows.payload_template import GeneralConfiguration, IOConfig, PayloadSchema
from tests.conftest import MOCKED_RSPY_WEBSITE

RS_SERVER_API_KEY = "RS_SERVER_API_KEY"
OWNER_ID = getpass.getuser()
CLUSTER_INFO = ClusterInfo("", "", "", "")


@pytest.fixture(name="dpr_client")
def get_dpr_client() -> DprClient:
    """Create a dpr client

    Args:
        href (str): rs_server href for local-mode

    Returns:
        DprClient: DprClient instance
    """
    client = RsClient(
        rs_server_href=MOCKED_RSPY_WEBSITE,
        rs_server_api_key=RS_SERVER_API_KEY,
        owner_id=OWNER_ID,
        logger=None,
    )
    return client.get_dpr_client()


@responses.activate
@pytest.mark.parametrize("process", ["mockup", DprProcessor.S1L0.value])
def test_dpr_client(mocker, dpr_client: DprClient, process: str, ogcapi_response_sample: dict):
    """Test nominal DPR service response"""

    # Mock response from DPR service
    responses.add(
        method=responses.POST,
        url=f"{MOCKED_RSPY_WEBSITE}/dpr/processes/{process}/execution",
        json=ogcapi_response_sample,
        status=status.HTTP_200_OK,
    )

    # Mock reading of the payload file (for the mockup process): return empty yaml bytes
    mocker.patch(
        "rs_client.ogcapi.dpr_client.prefect_utils.s3_read_bytes",
        return_value=b"empty:",
    )

    # Run the DPR processing
    assert dpr_client.run_process(process, CLUSTER_INFO, "", "", "", {}) == ogcapi_response_sample


@pytest.mark.asyncio
@pytest.mark.parametrize("local_mode", [True, False])
async def test_update_configuration(mocker, dpr_client: DprClient, local_mode):
    """Test DprClient.update_configuration"""

    payload_contents = """
reader_params:
  storage_options:
  key: ${S3_ACCESSKEY_CLUSTER}
  secret: ${S3_SECRETKEY_CLUSTER}
  client_kwargs:
    endpoint_url: ${S3_ENDPOINT_CLUSTER}
    region_name: ${S3_REGION_CLUSTER}

context_managers:
  - module: eopf.dask_utils.dask_context_manager
    context_manager: DaskContext
    parameters:
      cluster_type: gateway
      cluster_config:
        address: ${DASK_GATEWAY_ADDRESS}
        reuse_cluster: ${DASK_CLUSTER_INSTANCE}
        auth:
          type: jupyterhub
          api_token: ${JUPYTERHUB_API_TOKEN}
        auth_local_mode: # auth for local mode
          type: basic
          username: ${LOCAL_DASK_USERNAME}
          password: ${LOCAL_DASK_PASSWORD}

io:
  output_products:
  - path: s3://bucket/output
"""

    expected_results_local = """
reader_params:
  storage_options: null
  key: ${access_key}
  secret: ${secret_key}
  client_kwargs:
    endpoint_url: ${host_bucket}
    region_name: ${bucket_location}
context_managers:
  - module: eopf.dask_utils.dask_context_manager
    context_manager: DaskContext
    parameters:
      cluster_type: gateway
      cluster_config:
        address: address-value
        reuse_cluster: instance-value
        auth:
          type: basic
          username: ${LOCAL_DASK_USERNAME}
          password: ${LOCAL_DASK_PASSWORD}
io:
  output_products:
  - path: s3://bucket/output
"""

    expected_results_cluster = """
reader_params:
  storage_options: null
  key: ${S3_ACCESSKEY}
  secret: ${S3_SECRETKEY}
  client_kwargs:
    endpoint_url: ${S3_ENDPOINT}
    region_name: ${S3_REGION}
context_managers:
  - module: eopf.dask_utils.dask_context_manager
    context_manager: DaskContext
    parameters:
      cluster_type: gateway
      cluster_config:
        address: address-value
        reuse_cluster: instance-value
        auth:
          type: jupyterhub
          api_token: ${JUPYTERHUB_API_TOKEN}
io:
  output_products:
  - path: s3://bucket/output
"""

    dpr_client.local_mode = local_mode

    mock_s3_upload_empty = mocker.patch(
        "rs_client.ogcapi.dpr_client.prefect_utils.s3_upload_empty_file",
        new_callable=AsyncMock,
    )

    async def mock_upload(data, _s3_path, **__):
        """
        Mock uploading of the payload contents.
        Return the uploaded contents as text.
        """
        return data.decode("utf-8")

    mocker.patch("rs_client.ogcapi.dpr_client.prefect_utils.s3_upload_bytes", new=mock_upload)

    # Write dummy payload file
    with tempfile.NamedTemporaryFile() as tmp:
        tmp.write(payload_contents.encode("utf-8"))
        tmp.flush()

        uploaded_contents = await dpr_client.update_configuration(
            local_path=tmp.name,
            s3_path="",
            is_payload=True,
            DASK_GATEWAY_ADDRESS="address-value",
            DASK_CLUSTER_INSTANCE="instance-value",
        )

    mock_s3_upload_empty.assert_awaited_with("s3://bucket/output/.empty")
    assert yaml.safe_load(uploaded_contents) == yaml.safe_load(
        expected_results_local if local_mode else expected_results_cluster,
    )


# ---------------------------------------------------------------------------

# paths_to_delete logic tests (run_processor autoclean collection)


def _make_mock_product(mocker, *, prod_id, path, final_product, autoclean):
    """Create a mock output product with the given attributes."""
    prod = mocker.Mock()
    prod.id = prod_id
    prod.path = path
    prod.final_product = final_product
    prod.autoclean = autoclean
    return prod


def _setup_run_processor_mocks(mocker):
    """
    Patch all run_processor dependencies unrelated to paths_to_delete so that
    the function can complete without real S3/DPR infrastructure, and return the mocked DPR client.
    """
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mocker.Mock())
    mocker.patch("rs_workflows.dpr_flow.record_performance_indicators")
    mocker.patch("rs_workflows.dpr_flow.update_eopf_assets", return_value=[])

    mock_dpr_client = mocker.Mock()
    mock_dpr_client.run_process.return_value = mocker.Mock()
    mock_dpr_client.wait_for_job.return_value = None

    mock_flow_env = mocker.MagicMock()
    mock_flow_env.rs_client.get_dpr_client.return_value = mock_dpr_client
    mocker.patch("rs_workflows.dpr_flow.FlowEnv", return_value=mock_flow_env)

    mocker.patch(
        "rs_workflows.dpr_flow.prefect_utils.s3_download_dir",
        new_callable=AsyncMock,
    )
    return mock_dpr_client


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "is_local_path, log_exists",
    [
        pytest.param(True, True, id="local-log"),
        pytest.param(True, False, id="local-log-missing"),
        pytest.param(False, True, id="s3-log"),
        pytest.param(False, False, id="s3-log-missing"),
    ],
)
async def test_run_processor_reads_processor_logs(mocker, tmp_path, is_local_path, log_exists):
    """Read and dispatch processor logs from local and downloaded report folders."""
    _setup_run_processor_mocks(mocker)
    mock_logger = mocker.Mock()
    mocker.patch("rs_workflows.dpr_flow.get_logger", return_value=mock_logger)
    mock_download_dir = mocker.patch(
        "rs_workflows.dpr_flow.prefect_utils.s3_download_dir",
        new_callable=AsyncMock,
    )

    if is_local_path:
        s3_payload_run = str(tmp_path / "payload.yaml")
        log_file = tmp_path / "reports" / "payload.processor.log"
        if log_exists:
            log_file.parent.mkdir()
            log_file.write_text(
                "2026-04-17 11:56:08 - processor - ERROR - processor reported an error\n",
                encoding="utf-8",
            )
    else:
        s3_payload_run = "s3://bucket/payload.yaml"
        if log_exists:

            async def download_reports(s3_dir, local_dir):
                """Populate the temporary report directory as an S3 download would."""
                assert s3_dir == "s3://bucket"
                report_dir = Path(local_dir) / "reports"
                report_dir.mkdir()
                (report_dir / "payload.processor.log").write_text(
                    "2026-04-17 11:56:08 - processor - ERROR - processor reported an error\n",
                    encoding="utf-8",
                )

            mock_download_dir.side_effect = download_reports

    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io.output_products = []

    await run_processor.fn(
        env=mocker.Mock(),
        processor="s3_l0",
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run=s3_payload_run,
        input_products=[],
    )

    if is_local_path:
        mock_download_dir.assert_not_awaited()
        if log_exists:
            mock_logger.error.assert_called_once_with("processor reported an error")
        else:
            mock_logger.info.assert_any_call(f"No processor log file was found at: {str(log_file)!r}")
    else:
        mock_download_dir.assert_awaited_once()
        if log_exists:
            mock_logger.error.assert_called_once_with("processor reported an error")
        else:
            mock_logger.info.assert_any_call("No processor log file was uploaded under: 's3://bucket'")


@pytest.mark.asyncio
async def test_paths_to_delete_contains_autoclean_paths(mocker):
    """
    Verify that run_processor collects the paths of output products whose
    autoclean flag is True, and passes them to clean_paths.
    Products with autoclean=False must not appear in the list.
    """
    _setup_run_processor_mocks(mocker)
    mock_clean = mocker.patch("rs_workflows.dpr_flow.clean_paths")

    prod_autoclean = _make_mock_product(
        mocker,
        prod_id="p1",
        path="/shared/output/p1",
        final_product=True,
        autoclean=True,
    )
    prod_no_autoclean = _make_mock_product(
        mocker,
        prod_id="p2",
        path="/shared/output/p2",
        final_product=True,
        autoclean=False,
    )

    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io = mocker.Mock()
    payload.io.output_products = [prod_autoclean, prod_no_autoclean]

    await run_processor.fn(
        env=mocker.Mock(),
        processor="mockup",
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run="s3://bucket/payload.yaml",
        input_products=[],
    )

    mock_clean.assert_called_once()
    paths_called = mock_clean.call_args[0][0]
    assert "/shared/output/p1" in paths_called
    assert "/shared/output/p2" not in paths_called


@pytest.mark.asyncio
async def test_paths_to_delete_deduplicates_same_path(mocker):
    """
    Verify that run_processor does not add the same filesystem path twice to
    paths_to_delete even when multiple output products share the same path
    and all have autoclean=True.
    """
    _setup_run_processor_mocks(mocker)
    mock_clean = mocker.patch("rs_workflows.dpr_flow.clean_paths")

    shared_path = "/shared/output/common"
    prod_1 = _make_mock_product(mocker, prod_id="p1", path=shared_path, final_product=True, autoclean=True)
    prod_2 = _make_mock_product(mocker, prod_id="p2", path=shared_path, final_product=False, autoclean=True)

    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io = mocker.Mock()
    payload.io.output_products = [prod_1, prod_2]

    await run_processor.fn(
        env=mocker.Mock(),
        processor="mockup",
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run="s3://bucket/payload.yaml",
        input_products=[],
    )

    mock_clean.assert_called_once()
    paths_called = mock_clean.call_args[0][0]
    assert paths_called.count(shared_path) == 1


@pytest.mark.asyncio
async def test_paths_to_delete_empty_when_no_autoclean(mocker):
    """
    Verify that clean_paths is called with an empty list when no output product
    has autoclean=True, i.e. no cleanup is scheduled.
    """
    _setup_run_processor_mocks(mocker)
    mock_clean = mocker.patch("rs_workflows.dpr_flow.clean_paths")

    prod = _make_mock_product(mocker, prod_id="p1", path="/shared/output/p1", final_product=True, autoclean=False)

    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io = mocker.Mock()
    payload.io.output_products = [prod]
    payload.general_configuration = GeneralConfiguration(temporary__folder="/shared/tmp")

    await run_processor.fn(
        env=mocker.Mock(),
        processor="mockup",
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run="s3://bucket/payload.yaml",
        input_products=[],
    )

    mock_clean.assert_called_once()
    paths_called = mock_clean.call_args[0][0]
    assert paths_called == []


@pytest.mark.asyncio
async def test_paths_to_delete_independent_of_final_product_flag(mocker):
    """
    Verify that autoclean path collection is orthogonal to final_product:
    both final and non-final output products with autoclean=True must have
    their paths included in paths_to_delete.
    """
    _setup_run_processor_mocks(mocker)
    mock_clean = mocker.patch("rs_workflows.dpr_flow.clean_paths")

    prod_final_autoclean = _make_mock_product(
        mocker,
        prod_id="final",
        path="/shared/final",
        final_product=True,
        autoclean=True,
    )
    prod_intermediate_autoclean = _make_mock_product(
        mocker,
        prod_id="intermediate",
        path="/shared/intermediate",
        final_product=False,
        autoclean=True,
    )

    payload = mocker.Mock(autoclean_workflow_temporary_paths=[], general_configuration=None)
    payload.io = mocker.Mock()
    payload.io.output_products = [prod_final_autoclean, prod_intermediate_autoclean]

    await run_processor.fn(
        env=mocker.Mock(),
        processor="mockup",
        payload=payload,
        cluster_info=CLUSTER_INFO,
        s3_payload_run="s3://bucket/payload.yaml",
        input_products=[],
    )

    mock_clean.assert_called_once()
    paths_called = mock_clean.call_args[0][0]
    assert "/shared/final" in paths_called
    assert "/shared/intermediate" in paths_called


# ---------------------------------------------------------------------------
# rs-dpr-service logs streaming tests


class MockResponse:
    """Mock for requests.Response returned by http_session.get"""

    def __init__(self, status_code=200, lines=None):
        """Initialize the mock response with a status code and optional lines."""
        self.status_code = status_code
        self.lines = lines or []

    def iter_lines(self):
        """Mock iter_lines() method of requests.Response"""
        yield from self.lines


def test_stream_logs_nominal(mocker, dpr_client: DprClient):
    """Test streaming of the rs-dpr-service logs: several logs per event, multi-line logs and log levels."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")

    # Mock job check: not finished initially, then finished
    mock_get_job_info = mocker.patch.object(dpr_client, "get_job_info")
    mock_get_job_info.side_effect = [{"status": "running"}, {"status": "successful"}]

    mock_get.return_value = MockResponse(
        status_code=200,
        lines=[
            b"retry: 1000",
            b": connected",
            b"",
            # rs-dpr-service own log
            b"id: 0",
            b"data: 2026-10-28 08:29:04,338 - rs_dpr_service.dask.call_dask - DEBUG - Call 'ProcessorCaller.run'",
            b"",
            # rs-dpr-service own multi-line log
            b"id: 1",
            b"data: 2026-10-28 08:29:07,100 - rs_dpr_service.dask.call_dask - DEBUG - Python package versions:",
            b"data: [",
            b'data:   "affine==2.4.0"',
            b"data: ]",
            b"",
            # Raw EOPF output: several logs in a single event
            b"id: 2",
            b"data: 2026-10-28 08:29:14,634 - l0.s3.s3_l0_processor - INFO - Reading ADF",
            b"data: 2026-10-28 08:29:14,635 - l0.s3.s3_l0_processor - WARNING - Unable to get dump granule position",
            b"data: Traceback (most recent call last):",
            b"",
            b": keepalive",
            b"",
            # Continuation of the previous log, in a new event: keeps the previous level
            b"id: 3",
            b'data:   File "x.py", line 1',
            b"data: 2026-10-28 08:29:15,000 - l0.s3.s3_l0_processor - ERROR - Error log",
            b"data: CRITICAL:eopf:Critical line",
            # Log with an empty message, the message is on the next line
            b"data: 2026-10-28 08:29:16,000 - l0.cadu_processing.cadu_reader - INFO -",
            b"data: Workflow execution report",
        ],
    )

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    mock_logger.debug.assert_any_call(
        "2026-10-28 08:29:04,338 - rs_dpr_service.dask.call_dask - DEBUG - Call 'ProcessorCaller.run'",
    )
    mock_logger.debug.assert_any_call(
        "2026-10-28 08:29:07,100 - rs_dpr_service.dask.call_dask - DEBUG - Python package versions:\n"
        '[\n  "affine==2.4.0"\n]',
    )
    assert [call.args[0] for call in mock_logger.info.call_args_list] == [
        "Connecting to log stream from http://test/jobs/123/logs",
        "2026-10-28 08:29:14,634 - l0.s3.s3_l0_processor - INFO - Reading ADF",
        "2026-10-28 08:29:16,000 - l0.cadu_processing.cadu_reader - INFO -\nWorkflow execution report",
    ]
    assert [call.args[0] for call in mock_logger.warning.call_args_list] == [
        "2026-10-28 08:29:14,635 - l0.s3.s3_l0_processor - WARNING - Unable to get dump granule position\n"
        "Traceback (most recent call last):",
        '  File "x.py", line 1',
    ]
    assert [call.args[0] for call in mock_logger.error.call_args_list] == [
        "2026-10-28 08:29:15,000 - l0.s3.s3_l0_processor - ERROR - Error log",
        "CRITICAL:eopf:Critical line",
    ]


def test_stream_logs_processor_log_formats(mocker, dpr_client: DprClient):
    """Test that each EOPF, structlog and Python warning line of the processor output is a separate log."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")
    mocker.patch.object(dpr_client, "get_job_info", side_effect=[{"status": "running"}, {"status": "successful"}])

    eopf_info = "2026-12-07 17:58:37,089 : [INFO] s1_ard.computing.structure : structure : check_attributes :: Checking"
    eopf_warning = "2026-12-07 17:58:37,090 : [WARNING] eopf.store : store : open :: Missing attribute"
    eopf_error = "2026-12-07 18:02:55,858 : [ERROR] eopf.triggering.workflow : workflow : _handle_unit_exception :: KO"
    structlog_info = "2026-12-07 18:02:19 [info     ] Function import_slc_stack took 220.9483 seconds"
    python_warning = (
        "/usr/local/lib/python3.13/site-packages/s1_ard_core/readers/sarpy_sentinel_eopf.py:156: "
        "FutureWarning: DataTree.ds is deprecated, use DataTree.dataset instead."
    )
    warning_source = '  mappings.append(((swath, pol), (child, child.measurements.ds["slc"])))'
    traceback = "Traceback (most recent call last):"

    mock_get.return_value = MockResponse(
        status_code=200,
        lines=[
            b"id: 0",
            *[f"data: {line}".encode() for line in (eopf_info, eopf_warning, python_warning, warning_source)],
            *[f"data: {line}".encode() for line in (structlog_info, eopf_error, traceback)],
            b"",
        ],
    )

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    assert [call.args[0] for call in mock_logger.info.call_args_list] == [
        "Connecting to log stream from http://test/jobs/123/logs",
        eopf_info,
        structlog_info,
    ]
    assert [call.args[0] for call in mock_logger.warning.call_args_list] == [
        eopf_warning,
        f"{python_warning}\n{warning_source}",
    ]
    assert [call.args[0] for call in mock_logger.error.call_args_list] == [f"{eopf_error}\n{traceback}"]


def test_stream_logs_reconnection(mocker, dpr_client: DprClient):
    """Test stream_logs retries properly when connection exceptions occur."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")
    mocker.patch("time.sleep")

    mock_get_job_info = mocker.patch.object(dpr_client, "get_job_info")
    # First check: running. Second: running. Third: finished.
    mock_get_job_info.side_effect = [{"status": "running"}, {"status": "running"}, {"status": "successful"}]

    # 1. Connection error. 2. valid data
    mock_get.side_effect = [
        Exception("Connection dropped"),
        MockResponse(status_code=200, lines=[b"data: INFO:test:log"]),
    ]

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    assert mock_get.call_count == 2
    mock_logger.info.assert_any_call("INFO:test:log")


class BrokenMockResponse(MockResponse):
    """Mock for a requests.Response whose stream ends prematurely"""

    def iter_lines(self):
        """Yield the lines then raise a connection error"""
        yield from self.lines
        raise ConnectionError("Response ended prematurely")


def test_stream_logs_emits_each_event_in_real_time(mocker, dpr_client: DprClient):
    """Test each log is emitted as soon as its SSE event ends, not when the stream closes."""
    mock_logger = mocker.Mock()
    mocker.patch.object(dpr_client, "get_job_info", return_value={"status": "running"})
    logged_before_next_event: list[str] = []

    class LiveMockResponse(MockResponse):
        """Mock response checking what was logged while the stream is still open"""

        def iter_lines(self):
            """Yield two events and check the first one is logged before the second one is sent"""
            yield from [b"id: 0", b"data: 2026-10-28 08:29:04,338 - x - INFO - first log", b""]
            logged_before_next_event.extend(call.args[0] for call in mock_logger.info.call_args_list)
            yield from [b"id: 1", b"data: 2026-10-28 08:29:05,338 - x - INFO - second log", b""]

    mocker.patch.object(dpr_client.http_session, "get", return_value=LiveMockResponse())

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    assert "2026-10-28 08:29:04,338 - x - INFO - first log" in logged_before_next_event
    mock_logger.info.assert_any_call("2026-10-28 08:29:05,338 - x - INFO - second log")


def test_stream_logs_resumes_from_last_event_id(mocker, dpr_client: DprClient):
    """Test stream_logs keeps the received logs and resumes from the last event ID after a stream error."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")
    mocker.patch("time.sleep")
    mocker.patch.object(dpr_client, "get_job_info", return_value={"status": "running"})

    mock_get.side_effect = [
        BrokenMockResponse(status_code=200, lines=[b"id: 0", b"data: INFO:test:first log", b""]),
        MockResponse(status_code=200, lines=[b"id: 1", b"data: INFO:test:second log", b""]),
    ]

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    assert mock_get.call_count == 2
    assert "Last-Event-ID" not in mock_get.call_args_list[0].kwargs["headers"]
    assert mock_get.call_args_list[1].kwargs["headers"]["Last-Event-ID"] == "0"
    mock_logger.info.assert_any_call("INFO:test:first log")
    mock_logger.info.assert_any_call("INFO:test:second log")


def test_stream_logs_404_not_found(mocker, dpr_client: DprClient):
    """Test stream_logs cleanly exits on HTTP 404."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")

    mocker.patch.object(dpr_client, "get_job_info", return_value={"status": "running"})
    mock_get.return_value = MockResponse(status_code=404)

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    assert mock_get.call_count == 1
    mock_logger.warning.assert_called_with("Log stream endpoint returned 404 Not Found for job. Stopping stream logs.")


def test_stream_logs_job_finished(mocker, dpr_client: DprClient):
    """Test stream_logs exits immediately if the job is already terminal."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")

    mocker.patch.object(dpr_client, "get_job_info", return_value={"status": "successful"})

    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)

    mock_get.assert_not_called()


def test_wait_for_job_with_logger(mocker, dpr_client: DprClient):
    """Test wait_for_job invokes stream_logs appropriately."""
    mock_logger = mocker.Mock()
    mock_stream_logs = mocker.patch.object(dpr_client, "stream_logs")
    mock_super_wait = mocker.patch(
        "rs_client.ogcapi.dpr_client.OgcApiClient.wait_for_job",
        return_value={"message": "['result_ok']"},
    )

    job_status = {"jobID": "123"}
    result = dpr_client.wait_for_job(
        job_status=job_status,
        logger=mock_logger,
        process_id="s1_l0",
    )

    mock_stream_logs.assert_called_once()
    assert mock_stream_logs.call_args[0][0] == (f"{dpr_client.href_service}/dpr/processes/s1_l0/jobs/123/logs")

    mock_super_wait.assert_called_once()
    assert result == ["result_ok"]


def test_wait_for_job_without_process_id_uses_legacy_log_path(mocker, dpr_client: DprClient):
    """Keep the original log URL available for callers that do not provide a process ID."""
    mock_logger = mocker.Mock()
    mock_stream_logs = mocker.patch.object(dpr_client, "stream_logs")
    mocker.patch(
        "rs_client.ogcapi.dpr_client.OgcApiClient.wait_for_job",
        return_value={"message": "[]"},
    )

    dpr_client.wait_for_job(job_status={"jobID": "123"}, logger=mock_logger)

    mock_stream_logs.assert_called_once_with(
        f"{dpr_client.href_service}/dpr/jobs/123/logs",
        mock_logger,
    )


def test_stream_logs_stops_when_job_status_check_fails(mocker, dpr_client: DprClient):
    """Test stream_logs stops when checking the job status raises an exception."""
    mock_logger = mocker.Mock()
    mock_get = mocker.patch.object(dpr_client.http_session, "get")
    mocker.patch.object(dpr_client, "get_job_info", side_effect=Exception("status unavailable"))
    dpr_client.stream_logs("http://test/jobs/123/logs", mock_logger)
    mock_get.assert_not_called()
    mock_logger.error.assert_called_once_with("Failed to check job status. Stopping log streaming.")


# end of rs-dpr-service logs streaming tests
# ---------------------------------------------------------------------------


# generate_payload_path tests
# ---------------------------------------------------------------------------


JOB_ID = UUID("00000000-0000-4000-8000-000000000001")


async def test_generate_payload_path_hardcoded(monkeypatch):
    """Test generate_payload_path returns the hardcoded S3 path when k8s namespace flag is False."""

    # Ensure the flag is False (default)
    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", False)

    owner_id = "test_user"
    path = await dpr_module.generate_payload_path(owner_id, JOB_ID)

    # Check format: s3://prip-rs-playground/{owner_id}/YYYY-MM-DD--HH-MM-SS--{job_identifier}
    assert path.startswith("s3://prip-rs-playground/test_user/")
    # Verify timestamp format YYYY-MM-DD--HH-MM-SS followed by the job identifier
    timestamp_pattern = r"\d{4}-\d{2}-\d{2}--\d{2}-\d{2}-\d{2}--00000000-0000-4000-8000-000000000001$"
    assert re.search(timestamp_pattern, path)


async def test_generate_payload_path_shared_disk_success(monkeypatch, mocker):
    """Test generate_payload_path returns shared disk path when config is valid."""

    # Enable the shared disk path branch
    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", True)

    # Mock Prefect Variable.aget to return a valid storage configuration
    mock_variable_get = mocker.patch.object(dpr_module.Variable, "aget", new_callable=AsyncMock)
    mock_variable_get.return_value = {
        "storage_configuration": [
            {"kind": "other", "name": "test", "absolute_path": "/mnt/test"},
            {"kind": "shared_disk", "name": "shared1", "absolute_path": "/mnt/shared"},
            {"kind": "shared_disk", "name": "shared2", "absolute_path": "/mnt/shared2"},
        ],
    }

    owner_id = "test_user"
    path = await dpr_module.generate_payload_path(owner_id, JOB_ID)

    # Should use the first valid shared_disk
    assert path.startswith("/mnt/shared/test_user/")

    timestamp_pattern = r"\d{4}-\d{2}-\d{2}--\d{2}-\d{2}-\d{2}--00000000-0000-4000-8000-000000000001$"
    assert re.search(timestamp_pattern, path)


async def test_generate_payload_path_shared_disk_variable_error(monkeypatch, mocker):
    """Test generate_payload_path raises RuntimeError when Prefect variable cannot be retrieved."""

    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", True)

    # Mock Variable.aget to raise an exception
    mocker.patch.object(dpr_module.Variable, "aget", side_effect=Exception("Variable not found"))

    owner_id = "test_user"

    with pytest.raises(RuntimeError, match=r"Unable to load Prefect variable 'processing-storage-configuration'"):
        await dpr_module.generate_payload_path(owner_id, JOB_ID)


async def test_generate_payload_path_shared_disk_no_valid_config(monkeypatch, mocker):
    """Test generate_payload_path raises RuntimeError when no valid shared_disk config found."""

    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", True)

    # Mock Variable.aget to return config without valid shared_disk entries
    mock_variable_get = mocker.patch.object(dpr_module.Variable, "aget", new_callable=AsyncMock)
    mock_variable_get.return_value = {
        "storage_configuration": [
            {"kind": "shared_disk", "name": "", "absolute_path": "/mnt/shared"},  # missing name
            {"kind": "shared_disk", "name": "shared1", "absolute_path": ""},  # missing path
            {"kind": "other", "name": "test", "absolute_path": "/mnt/test"},  # wrong kind
        ],
    }

    owner_id = "test_user"

    with pytest.raises(
        RuntimeError,
        match=r"Unable to find a shared disk path in Prefect variable 'processing-storage-configuration'",
    ):
        await dpr_module.generate_payload_path(owner_id, JOB_ID)


async def test_generate_payload_path_shared_disk_empty_config(monkeypatch, mocker):
    """Test generate_payload_path raises RuntimeError when storage_configuration is empty."""

    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", True)

    mock_variable_get = mocker.patch.object(dpr_module.Variable, "aget", new_callable=AsyncMock)
    mock_variable_get.return_value = {"storage_configuration": []}

    owner_id = "test_user"

    with pytest.raises(
        RuntimeError,
        match=r"Unable to find a shared disk path in Prefect variable 'processing-storage-configuration'",
    ):
        await dpr_module.generate_payload_path(owner_id, JOB_ID)


async def test_generate_payload_path_shared_disk_missing_storage_configuration_key(monkeypatch, mocker):
    """Test generate_payload_path raises RuntimeError when storage_configuration key is missing."""

    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", True)

    mock_variable_get = mocker.patch.object(dpr_module.Variable, "aget", new_callable=AsyncMock)
    mock_variable_get.return_value = {}  # missing storage_configuration key

    owner_id = "test_user"

    with pytest.raises(
        RuntimeError,
        match=r"Unable to find a shared disk path in Prefect variable 'processing-storage-configuration'",
    ):
        await dpr_module.generate_payload_path(owner_id, JOB_ID)


async def test_generate_payload_path_unique_per_job(monkeypatch):
    """Concurrent runs started in the same second get different payload paths."""
    monkeypatch.setattr(dpr_module, "KUBERENETES_COMMON_NAMESPACE_FOR_DASK_AND_PREFECT", False)
    monkeypatch.setattr(dpr_module.time, "strftime", lambda _format: "2026-12-09--17-18-44")

    paths = {
        await dpr_module.generate_payload_path("test_user", job_id)
        for job_id in (UUID("00000000-0000-4000-8000-000000000001"), UUID("00000000-0000-4000-8000-000000000002"))
    }

    assert paths == {
        "s3://prip-rs-playground/test_user/2026-12-09--17-18-44--00000000-0000-4000-8000-000000000001",
        "s3://prip-rs-playground/test_user/2026-12-09--17-18-44--00000000-0000-4000-8000-000000000002",
    }


# end of generate_payload_path tests
# ---------------------------------------------------------------------------


def _temporary_payload(mocker, tmp_path):
    """Create this attempt's scratch and CPM paths alongside another attempt and a retained output."""
    job_id, attempt_id = uuid4(), uuid4()
    job = tmp_path / "shared disk" / str(job_id)
    temporary = job / "temporary" / str(attempt_id)
    scratch = job / "workflow-temporary" / str(attempt_id)
    other = job / "workflow-temporary" / str(uuid4())
    output = job / "persistent-output"
    for path in (temporary, scratch, other, output):
        path.mkdir(parents=True)
        (path / "data").write_text("data")
    payload = mocker.Mock(
        temporary_job_id=job_id,
        temporary_attempt_id=attempt_id,
        autoclean_workflow_temporary_paths=[str(scratch)],
        general_configuration=GeneralConfiguration(
            temporary__folder=temporary.as_uri(),
            autoclean_temporary_folder=True,
        ),
    )
    payload.io.output_products = [
        _make_mock_product(mocker, prod_id="output", path=str(output), final_product=True, autoclean=True),
    ]
    return payload, temporary, scratch, other, output


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError("Processing task failed: worker crashed"),
        RuntimeError("Processing task failed: scheduler-connection-lost"),
        RuntimeError("DPR job dismissed"),
        ConnectionError("DPR service connection lost"),
        TimeoutError("DPR monitoring timed out"),
        asyncio.CancelledError(),
    ],
)
async def test_dpr_error_cleans_only_owned_temporary_directories(mocker, tmp_path, failure):
    """Errors, including uncertain connection failures, clean only this attempt, as explicitly requested."""
    client = _setup_run_processor_mocks(mocker)
    client.wait_for_job.side_effect = failure
    payload, temporary, scratch, other, output = _temporary_payload(mocker, tmp_path)

    for _ in range(2):
        with pytest.raises(type(failure)):
            await run_processor.fn(mocker.Mock(), "mockup", payload, CLUSTER_INFO, "s3://bucket/payload.yaml", [])

    assert not temporary.exists()
    assert not scratch.exists()
    assert (other / "data").exists()
    assert (output / "data").exists()
    assert tmp_path.exists()


@pytest.mark.asyncio
async def test_dpr_submission_connection_failure_cleans_owned_directories(mocker, tmp_path):
    """A request error may happen after submission; cleanup is still attempted with the accepted risk."""
    client = _setup_run_processor_mocks(mocker)
    client.run_process.side_effect = ConnectionError("connection lost during submission")
    payload, temporary, scratch, other, output = _temporary_payload(mocker, tmp_path)
    with pytest.raises(ConnectionError):
        await run_processor.fn(mocker.Mock(), "mockup", payload, CLUSTER_INFO, "s3://bucket/payload.yaml", [])
    assert not temporary.exists() and not scratch.exists()
    assert (other / "data").exists() and (output / "data").exists()


def test_cleanup_rejects_unowned_paths_and_symlinked_parents(mocker, tmp_path):
    """Root, retained outputs, other attempts, and symlinked run directories are never cleanup targets."""
    payload, temporary, scratch, other, output = _temporary_payload(mocker, tmp_path)
    symlink_job = tmp_path / str(uuid4())
    symlink_job.symlink_to(scratch.parent.parent, target_is_directory=True)
    payload.autoclean_workflow_temporary_paths += [
        str(tmp_path),
        str(output),
        str(other),
        str(symlink_job / "workflow-temporary" / str(payload.temporary_attempt_id)),
    ]
    logger = mocker.Mock()
    clean_owned_temporary_paths(payload, logger)
    assert not temporary.exists() and not scratch.exists()
    assert (other / "data").exists() and (output / "data").exists()
    assert symlink_job.is_symlink() and tmp_path.exists()
    assert logger.error.call_count == 4


def test_cleanup_rejects_symlinked_scratch_parent(mocker, tmp_path):
    """A replaced scratch parent cannot redirect cleanup into another directory."""
    job_id, attempt_id = uuid4(), uuid4()
    job = tmp_path / str(job_id)
    target = tmp_path / "another-run"
    job.mkdir()
    (target / str(attempt_id)).mkdir(parents=True)
    (target / str(attempt_id) / "data").write_text("data")
    (job / "workflow-temporary").symlink_to(target, target_is_directory=True)
    payload = mocker.Mock(
        temporary_job_id=job_id,
        temporary_attempt_id=attempt_id,
        autoclean_workflow_temporary_paths=[str(job / "workflow-temporary" / str(attempt_id))],
        general_configuration=None,
    )
    logger = mocker.Mock()
    clean_owned_temporary_paths(payload, logger)
    assert (target / str(attempt_id) / "data").exists()
    logger.error.assert_called_once()


def test_cleanup_refuses_unsafe_platform(mocker, tmp_path):
    """Without symlink-resistant removal support, leave the attempt untouched."""
    payload, temporary, scratch, other, output = _temporary_payload(mocker, tmp_path)
    mocker.patch("rs_workflows.dpr_flow.shutil.rmtree.avoids_symlink_attacks", False)
    logger = mocker.Mock()
    clean_owned_temporary_paths(payload, logger)
    assert all((path / "data").exists() for path in (temporary, scratch, other, output))
    logger.error.assert_called_once()


@pytest.mark.asyncio
async def test_success_keeps_workflow_temporary_path(mocker, tmp_path):
    """The existing CPM temporary cleanup still runs after success."""
    _setup_run_processor_mocks(mocker)
    payload, temporary, scratch, other, output = _temporary_payload(mocker, tmp_path)
    payload.io.output_products = []
    await run_processor.fn(mocker.Mock(), "mockup", payload, CLUSTER_INFO, "s3://bucket/payload.yaml", [])
    assert scratch.exists() and not temporary.exists()
    assert (other / "data").exists() and (output / "data").exists()


def test_prefect_task_keeps_private_cleanup_paths(mocker, tmp_path):
    """Task submission retains cleanup metadata excluded from the processor payload."""
    client = _setup_run_processor_mocks(mocker)
    client.wait_for_job.side_effect = RuntimeError("Processing task failed: worker crashed")
    job_id, attempt_id = uuid4(), uuid4()
    scratch = tmp_path / str(job_id) / "workflow-temporary" / str(attempt_id)
    scratch.mkdir(parents=True)
    payload = PayloadSchema(
        temporary_job_id=job_id,
        temporary_attempt_id=attempt_id,
        autoclean_workflow_temporary_paths=[str(scratch)],
        io=IOConfig(),
    )

    @flow
    def run():
        return run_processor.submit(
            FlowEnvArgs(owner_id="test"),
            "mockup",
            payload,
            CLUSTER_INFO,
            "s3://bucket/payload.yaml",
            [],
        ).result()

    with pytest.raises(RuntimeError, match="worker crashed"):
        run()
    assert not scratch.exists()
