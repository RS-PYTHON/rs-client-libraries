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

"""Test the prefect_utils module"""

import getpass
import os
import socket
import tempfile
from contextlib import suppress
from importlib import reload
from unittest.mock import AsyncMock, Mock, mock_open, patch

import anyio
import pytest
import requests
import responses
from botocore.exceptions import ClientError
from prefect.blocks.system import Secret
from prefect.exceptions import ObjectNotFound
from prefect_aws import S3Bucket

from rs_client.osam_client import BucketCredentials
from rs_common import prefect_utils

from .conftest import MOCKED_BUCKET

OWNER_ID = "OWNER_ID"


def set_local_mode(value: bool, monkeypatch):
    """Configure local or cluster mode"""
    monkeypatch.setenv("RSPY_LOCAL_MODE", str(value))
    reload(prefect_utils)


@pytest.fixture(name="set_env", autouse=True)
def __set_env(monkeypatch):
    """Fixture to set environment"""
    monkeypatch.setenv("JUPYTERHUB_USER", OWNER_ID)
    monkeypatch.setenv("RSPY_HOST_USER", OWNER_ID)


async def test_get_ip_address():
    """Test get_ip_address function"""
    assert prefect_utils.get_ip_address() == socket.gethostbyname(socket.gethostname())


async def test_read_apikey(monkeypatch, mocker):
    """Test the read_apikey function"""

    # Only in cluster mode
    set_local_mode(False, monkeypatch)

    # Mock the getpass.getpass function
    apikey = "my_apikey"
    mocker.patch.object(getpass, "getpass", return_value=apikey)

    # Don't really save to .env file. See: https://docs.python.org/3.3/library/unittest.mock.html#mock-open
    opened = mock_open()
    with patch("builtins.open", opened, create=True):
        await prefect_utils.read_apikey(optional=False, save_to_env=True)
        assert os.environ["RSPY_APIKEY"] == apikey
    opened.assert_called_once_with(os.path.expanduser("~/.env"), "a", encoding="utf-8")
    handle = opened()
    handle.write.assert_called_once_with(f"\nRSPY_APIKEY={apikey}\n")


@pytest.mark.parametrize("local_mode", [True, False], ids=["local", "cluster"])
async def test_init_prefect_blocks(monkeypatch, mock_prefect, local_mode):  # pylint: disable=unused-argument
    """Test the init_prefect_blocks function"""

    # Set local or cluster mode
    set_local_mode(local_mode, monkeypatch)

    # Remove the existing blocks, if any
    user_block_name = prefect_utils.format_env_user(prefect_utils.BLOCK_NAME_ENV_USER, OWNER_ID)
    with suppress(ValueError):
        await Secret.delete(prefect_utils.BLOCK_NAME_ENV_GLOBAL)
    with suppress(ValueError):
        await Secret.delete(user_block_name)

    # Environment variables for all users
    env_global = {
        "RSPY_LOCAL_MODE": "1" if local_mode else "0",
        "RSPY_PREFECT_URL": "http://localhost:4200",
        "PREFECT_BUCKET_NAME": "PREFECT_BUCKET_NAME",
        "PREFECT_BUCKET_FOLDER": "PREFECT_BUCKET_FOLDER",
        "POSTGRES_USER": "test_user",
        "POSTGRES_PASSWORD": "test_pass",
        "POSTGRES_HOST": "test_host",
        "POSTGRES_PORT": "5432",
        "POSTGRES_PI_DB": "test_db",
        "LOCAL_DASK_USERNAME": "LOCAL_DASK_USERNAME",
        "LOCAL_DASK_PASSWORD": "LOCAL_DASK_PASSWORD",
    }

    # In local mode, they must be set in the env
    if local_mode:
        for key, value in env_global.items():
            monkeypatch.setenv(key, value)

        # These ones will be set by the prefect init
        for key in [
            "JUPYTERHUB_API_TOKEN",
            "DASK_GATEWAY_ADDRESS",
        ]:
            env_global[key] = ""

    # In cluster mode, they must be set in a prefect block
    else:
        env_global["TEMPO_ENDPOINT"] = "TEMPO_ENDPOINT"
        await Secret(value=env_global).save(  # type: ignore[arg-type]
            prefect_utils.BLOCK_NAME_ENV_GLOBAL,
            overwrite=True,
        )

    # Any other env var for the current user
    env_user = {
        "RSPY_APIKEY": "RSPY_APIKEY",
    }
    for key, value in env_user.items():
        monkeypatch.setenv(key, value)

    env_user.update(
        {
            # Default bucket credentials
            "S3_ACCESSKEY": "ak0",
            "S3_SECRETKEY": "sk0",
            "S3_ENDPOINT": "endpoint0",
            "S3_REGION": "region0",
            # Add extra bucket credentials
            "S3_OBS1_ACCESSKEY": "ak1",
            "S3_OBS1_SECRETKEY": "sk1",
            "S3_OBS1_ENDPOINT": "endpoint1",
            "S3_OBS1_REGION": "region1",
            # Add extra bucket credentials
            "S3_OBS2_ACCESSKEY": "ak2",
            "S3_OBS2_SECRETKEY": "sk2",
            "S3_OBS2_ENDPOINT": "endpoint2",
            "S3_OBS2_REGION": "region2",
        },
    )

    # Call the function
    await prefect_utils.init_prefect_blocks()

    async def mock_get_credentials() -> BucketCredentials:
        """Mock the osam get_credenitals() method"""
        return BucketCredentials(access_key="ak0", secret_key="sk0", endpoint="endpoint0", region="region0")

    osam_client = Mock()
    osam_client.get_credentials = mock_get_credentials

    # Add user's credentials
    await prefect_utils.save_bucket_credentials(
        osam_client,
        {
            "obs1": BucketCredentials(access_key="ak1", secret_key="sk1", endpoint="endpoint1", region="region1"),
            "obs2": BucketCredentials(access_key="ak2", secret_key="sk2", endpoint="endpoint2", region="region2"),
        },
    )

    # Check that the blocks were written with the right values
    assert env_global == (await Secret.load(prefect_utils.BLOCK_NAME_ENV_GLOBAL)).get()
    assert env_user == (await Secret.load(user_block_name)).get()

    # Check that the values were saved as env vars
    for key, value in {**env_global, **env_user}.items():
        assert os.environ[key] == value

    # If we call the block init a second time, nothing changes
    await prefect_utils.init_prefect_blocks()
    assert env_global == (await Secret.load(prefect_utils.BLOCK_NAME_ENV_GLOBAL)).get()
    assert env_user == (await Secret.load(user_block_name)).get()

    # Remove credentials and check that they are missing from the user block
    await prefect_utils.remove_bucket_credentials("obs2")
    for key in list(env_user.keys()):
        if "OBS2" in key:
            env_user.pop(key)
    assert env_user == (await Secret.load(user_block_name)).get()


@responses.activate
def test_read_artifact(monkeypatch):
    """Test the read_artifact function"""
    monkeypatch.setenv("PREFECT_API_URL", "https://prefect")
    my_data = {"my": "data"}
    responses.post(url=f"{os.environ['PREFECT_API_URL']}/artifacts/filter", json=[{"data": my_data}])
    assert prefect_utils.read_artifact(requests.Session(), "flow_run_id", "artifact_key") == my_data


@pytest.mark.asyncio
async def test_wait_for_deployment(mocker):
    """Test the wait_for_deployment function"""

    wait = 0.1

    # Mock read_deployment_by_name to fail twice, then succeed
    mock_read_deployment = mocker.patch(
        "prefect.client.orchestration._deployments.client.DeploymentAsyncClient.read_deployment_by_name",
        new_callable=AsyncMock,
        side_effect=[ObjectNotFound(RuntimeError("not found")), ObjectNotFound(RuntimeError("not found")), None],
    )

    # Test nominal case
    await prefect_utils.wait_for_deployment("name", wait)
    assert mock_read_deployment.call_count == 3

    # Test timeout
    mock_read_deployment.side_effect = [ObjectNotFound(RuntimeError("not found"))] * 3
    with pytest.raises(ObjectNotFound):
        await prefect_utils.wait_for_deployment("name", wait, max_retry=2)


async def test_bucket_functions(monkeypatch, mocker):
    """Test the bucket function"""

    # Set env vars for the bucket
    for key, value in {
        "PREFECT_BUCKET_NAME": "PREFECT_BUCKET_NAME",
        "PREFECT_BUCKET_FOLDER": "PREFECT_BUCKET_FOLDER",
        "S3_ACCESSKEY": "S3_ACCESSKEY",
        "S3_SECRETKEY": "S3_SECRETKEY",
        "S3_REGION": "region3",
        "S3_ENDPOINT": "https://endpoint3",
    }.items():
        monkeypatch.setenv(key, value)

    # Spy on functions
    spy_save = mocker.spy(S3Bucket, "save")
    spy_get_s3_bucket = mocker.spy(prefect_utils, "get_s3_bucket")

    # Call the function several times
    for _ in range(5):
        await prefect_utils.get_share_bucket()

    # Check that the spied functions were called only 0 or 1 time.
    # They are called 0 times if you reuse the same prefect env and the block was already created.
    assert spy_save.call_count <= 1
    assert spy_get_s3_bucket.call_count <= 1

    #
    # Test bucket operations, just call the functions, don't check the underlying s3 functions

    mocker.patch.object(S3Bucket, "aupload_from_path", my_spy := AsyncMock())
    await prefect_utils.s3_upload_file("from_path", "s3_path")
    my_spy.assert_called_once()

    # s3_upload_empty_file uploads in-memory bytes (no temp file) via aupload_from_file_object
    mocker.patch.object(S3Bucket, "aupload_from_file_object", my_spy := AsyncMock())
    await prefect_utils.s3_upload_empty_file("s3_path")
    my_spy.assert_called_once()

    mocker.patch.object(S3Bucket, "aupload_from_folder", my_spy := AsyncMock())
    await prefect_utils.s3_upload_dir("from_folder", "s3_path")
    my_spy.assert_called_once()

    mocker.patch.object(S3Bucket, "adownload_object_to_path", my_spy := AsyncMock())
    await prefect_utils.s3_download_file("s3_path", "to_path")
    my_spy.assert_called_once()

    mocker.patch.object(S3Bucket, "aget_directory", my_spy := AsyncMock())
    await prefect_utils.s3_download_dir("s3_path", "local_path")
    my_spy.assert_called_once()

    # s3_copy_from_s3 copies all objects found under a prefix
    s3_bucket = Mock(bucket_name="bucket")
    s3_client = Mock()
    s3_client.list_objects_v2.return_value = {"Contents": [{"Key": "source/prefix/file"}]}
    mocker.patch.object(
        prefect_utils,
        "get_s3_bucket",
        side_effect=lambda s3_path: (
            s3_bucket,
            "source/prefix" if s3_path == "s3://bucket/source/prefix" else "destination/prefix",
        ),
    )
    mocker.patch.object(s3_bucket, "_get_s3_client", return_value=s3_client)
    await prefect_utils.s3_copy_from_s3("s3://bucket/source/prefix", "s3://bucket/destination/prefix")
    s3_client.copy_object.assert_called_once_with(
        CopySource={"Bucket": "bucket", "Key": "source/prefix/file"},
        Bucket="bucket",
        Key="destination/prefix/file",
    )

    # s3_bucket._get_bucket_resource().objects.filter(...) should return a list of mock objects
    mocker.patch.object(S3Bucket, "_get_bucket_resource", Mock())
    Mock.filter = Mock(return_value=[Mock()])
    # Spy on s3_bucket._get_s3_client().delete_objects(...)
    mocker.patch.object(S3Bucket, "_get_s3_client", Mock())
    Mock.delete_objects = (spy_delete_objects := Mock())
    # Call the function
    prefect_utils.s3_delete("s3_prefix")
    spy_delete_objects.assert_called_once()


async def test_s3_upload_bytes_uploads_in_memory(mocker):
    """s3_upload_bytes streams in-memory bytes straight to S3, without touching the disk."""
    captured: dict = {}

    async def fake_upload(from_file_object, to_path, **_kwargs):
        captured["to_path"] = to_path
        captured["contents"] = from_file_object.read()
        return "uploaded"

    mock_bucket = mocker.Mock()
    mock_bucket.aupload_from_file_object = AsyncMock(side_effect=fake_upload)
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(mock_bucket, "key"))

    result = await prefect_utils.s3_upload_bytes(b"hello world", "s3://bucket/key")

    assert result == "uploaded"
    assert captured["to_path"] == "key"
    assert captured["contents"] == b"hello world"
    mock_bucket.aupload_from_file_object.assert_awaited_once()


async def test_s3_read_bytes_reads_in_memory(mocker):
    """s3_read_bytes reads an object's bytes straight from S3, without touching the disk."""
    mock_bucket = mocker.Mock()
    mock_bucket.aread_path = AsyncMock(return_value=b"file contents")
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(mock_bucket, "key"))

    result = await prefect_utils.s3_read_bytes("s3://bucket/key")

    assert result == b"file contents"
    mock_bucket.aread_path.assert_awaited_once_with("key")


async def test_upload_payload_bytes_local_path():
    """Test upload_payload_bytes writes to local file path."""
    # Create a temp file
    with tempfile.NamedTemporaryFile(delete=False, suffix=".yaml") as tmp:
        tmp_path = tmp.name

    try:
        test_data = b"test yaml content\n"
        await prefect_utils.upload_payload_bytes(test_data, tmp_path)
        assert os.path.exists(tmp_path)
        async with await anyio.open_file(tmp_path, "rb") as f:
            assert await f.read() == test_data
    finally:
        # Cleanup
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


async def test_upload_payload_bytes_s3_path():
    """Test upload_payload_bytes routes to s3_upload_bytes for S3 paths."""

    # Mock s3_upload_bytes
    with patch("rs_common.prefect_utils.s3_upload_bytes", new=AsyncMock(return_value="s3://bucket/key")) as mock_s3:
        test_data = b"test data"
        await prefect_utils.upload_payload_bytes(test_data, "s3://bucket/key")
        mock_s3.assert_awaited_once_with(test_data, "s3://bucket/key")


async def test_delete_payload_file_local_path():
    """Test delete_payload_file removes local file."""

    with tempfile.NamedTemporaryFile(delete=False, suffix=".yaml") as tmp:
        tmp_path = tmp.name

    try:
        # Create the file first
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write("test content")
        assert os.path.exists(tmp_path)

        # Delete the file
        prefect_utils.delete_payload_file(tmp_path)
        assert not os.path.exists(tmp_path)
    finally:
        # Note: file already deleted, but we try to clean up anyway
        pass


async def test_delete_payload_file_missing_local_path():
    """Test delete_payload_file handles missing local file gracefully."""

    # Should not raise FileNotFoundError
    prefect_utils.delete_payload_file("/nonexistent/path.yaml")
    # If we get here without exception, the test passes


async def test_delete_payload_file_s3_path():
    """Test delete_payload_file routes to s3_delete for S3 paths."""

    # Mock s3_delete
    with patch("rs_common.prefect_utils.s3_delete") as mock_s3:
        prefect_utils.delete_payload_file("s3://bucket/key")
        mock_s3.assert_called_once_with("s3://bucket/key", log=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("max_concurrency", [1, 2, 16])
async def test_s3_upload_dir_bounded(tmp_path, mocker, max_concurrency):
    """Upload every file once, preserving relative keys and upload options."""
    (tmp_path / "nested").mkdir()
    (tmp_path / "first.bin").write_bytes(b"first")
    (tmp_path / "nested" / "second.bin").write_bytes(b"second")
    bucket = Mock(bucket_name="test-bucket")
    bucket._join_bucket_folder.return_value = "base/output"  # pylint: disable=protected-access
    client = bucket.credentials.get_s3_client.return_value
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(bucket, "output"))

    result = await prefect_utils.s3_upload_dir(
        tmp_path,
        "s3://test-bucket/output",
        max_concurrency=max_concurrency,
        ExtraArgs={"ContentType": "application/octet-stream"},
    )

    assert result == "output"
    assert client.upload_file.call_count == 2
    for relative in ("first.bin", "nested/second.bin"):
        client.upload_file.assert_any_call(
            Filename=str(tmp_path / relative),
            Bucket="test-bucket",
            Key=f"base/output/{relative}",
            ExtraArgs={"ContentType": "application/octet-stream"},
        )
    bucket.aupload_from_folder.assert_not_called()


@pytest.mark.asyncio
async def test_s3_upload_dir_bounded_empty(tmp_path, mocker):
    """Empty folders, including nested empty directories, need no S3 client."""
    (tmp_path / "empty").mkdir()
    bucket = Mock()
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(bucket, "output"))

    assert await prefect_utils.s3_upload_dir(tmp_path, "s3://bucket/output", max_concurrency=2) == "output"
    bucket.credentials.get_s3_client.assert_not_called()
    bucket.aupload_from_folder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("max_concurrency", [0, -1])
async def test_s3_upload_dir_invalid_concurrency(tmp_path, mocker, max_concurrency):
    """Reject nonpositive worker counts before accessing S3."""
    bucket = Mock()
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(bucket, "output"))

    with pytest.raises(ValueError, match="max_concurrency must be greater than zero"):
        await prefect_utils.s3_upload_dir(tmp_path, "s3://bucket/output", max_concurrency=max_concurrency)
    bucket.credentials.get_s3_client.assert_not_called()


@pytest.mark.asyncio
async def test_s3_upload_dir_bounded_failure(tmp_path, mocker):
    """An S3 upload failure must propagate to the normalization caller."""
    (tmp_path / "payload").write_bytes(b"payload")
    bucket = Mock(bucket_name="test-bucket")
    bucket._join_bucket_folder.return_value = "output"  # pylint: disable=protected-access
    bucket.credentials.get_s3_client.return_value.upload_file.side_effect = RuntimeError("S3 upload failed")
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(bucket, "output"))

    with pytest.raises(RuntimeError, match="S3 upload failed"):
        await prefect_utils.s3_upload_dir(tmp_path, "s3://test-bucket/output", max_concurrency=2)


def test_s3_bucket_exists(mocked_s3, mocker, s3_buckets_exist):  # pylint: disable=unused-argument
    """An existing bucket is found, a missing one isn't."""
    mocker.stop(s3_buckets_exist)  # Test the real function, not the mock of the autouse fixture
    mocker.patch.dict(prefect_utils.S3_BUCKETS, clear=True)
    assert prefect_utils.s3_bucket_exists(MOCKED_BUCKET) is True
    assert prefect_utils.s3_bucket_exists("missing-bucket") is False


def test_s3_bucket_exists_raises_other_errors(mocker, s3_buckets_exist):
    """The errors other than a missing bucket, e.g. a forbidden access, are raised."""
    mocker.stop(s3_buckets_exist)  # Test the real function, not the mock of the autouse fixture
    bucket = Mock()
    bucket.credentials.get_s3_client.return_value.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "403", "Message": "Forbidden"}},
        "HeadBucket",
    )
    mocker.patch.object(prefect_utils, "get_s3_bucket", return_value=(bucket, ""))
    with pytest.raises(ClientError):
        prefect_utils.s3_bucket_exists("forbidden-bucket")
