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

"""Utility Python module for the tutorials, to be shared with the prefect or dask workers.

WARNING: AFTER EACH MODIFICATION, RESTART THE JUPYTER NOTEBOOK KERNEL !
"""

import asyncio
import getpass
import io
import json
import os
import re
import socket
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import UUID

import anyio
import boto3
import requests
from botocore.client import Config
from fastapi.concurrency import run_in_threadpool
from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.client.schemas.objects import FlowRun
from prefect.exceptions import ObjectNotFound
from prefect.utilities.asyncutils import sync_compatible
from prefect.variables import Variable
from prefect_aws import AwsCredentials, S3Bucket
from prefect_aws.client_parameters import AwsClientParameters
from pydantic import SecretStr

from rs_client.osam_client import BucketCredentials, OsamClient
from rs_client.rs_client import RsClient
from rs_common.logging import Logging
from rs_common.utils import env_bool

# In local mode, all your services are running locally.
# In cluster mode, we use the services deployed on the RS-Server website.
# This configuration is set in an environment variable.
LOCAL_MODE: bool = False
CLUSTER_MODE: bool = not LOCAL_MODE

# Current user
OWNER_ID: str = ""

# Prefect block and variable names
BLOCK_NAME_ENV_GLOBAL: str = "env-vars"
BLOCK_NAME_ENV_USER: str = "env-vars-{0}"  # env variables for the user/owner_id
BLOCK_NAME_SHARE_BUCKET_GLOBAL: str = "share-bucket"
BLOCK_NAME_SHARE_BUCKET_USER: str = "share-bucket-{0}"  # share bucket for the user/owner_id
VAR_NAME_STORAGE_CONFIG: str = "processing-storage-configuration"

# S3 bucket object for each bucket name.
S3_BUCKETS: dict[str, S3Bucket] = {}

lock = Lock()

logger = Logging.default(__name__)

CONFIG_DIR = Path(__file__).parent.parent / "config"


def init_global_env(new_owner_id: str | None = None):
    """
    Init the global variables above from the env vars.
    Needs to be called from the client, then called again from the prefect workers.

    Args:
        new_owner_id: new ower/user id, if known.
    """
    global LOCAL_MODE, CLUSTER_MODE, OWNER_ID

    LOCAL_MODE = env_bool("RSPY_LOCAL_MODE", default=False)
    CLUSTER_MODE = not LOCAL_MODE

    # Override the owner id or read it from the env vars
    if new_owner_id:
        OWNER_ID = new_owner_id
    else:
        OWNER_ID = os.getenv("JUPYTERHUB_USER", "") if CLUSTER_MODE else os.getenv("RSPY_HOST_USER", "")


# Init the global variables
init_global_env()


def get_ip_address() -> str:
    """Return IP address, see: https://stackoverflow.com/a/166520"""
    return socket.gethostbyname(socket.gethostname())


def format_env_user(block_name: str, any_owner_id: str):
    """Format the Prefect secret block for the current user"""
    name = block_name.format(any_owner_id).lower()
    return re.sub("[^a-zA-Z0-9]", "-", name)  # replace special characters by dash


def _append_apikey_to_env(apikey: str) -> None:
    """Append the API key to the user's ~/.env file (blocking I/O, run off the event loop)."""
    with open(os.path.expanduser("~/.env"), "a", encoding="utf-8") as env_file:
        env_file.write(f"\nRSPY_APIKEY={apikey}\n")


@sync_compatible
async def read_apikey(optional: bool = False, save_to_env: bool = True) -> None:
    """
    Read the API key, either from the environment variable or from an interactive input form.

    Args:
        optional (bool): If False and if the env var is missing, ask it from an interactive input form.
        save_to_env (bool): If True, saves the API key to the ~/.env file.
    """
    # No API key in local mode
    if LOCAL_MODE:
        return

    # If the API is saved as an env var in the ~/.env file, then it has already
    # been read automatically by rs-infra-core/.github/jupyter/resources/00-read-env.py
    apikey = os.getenv("RSPY_APIKEY")
    if apikey:
        logger.debug(f"Use API key (probably from '~/.env'): '{apikey[:4]}***'")
    elif optional:
        logger.debug("Don't use any API key")
    else:
        # Else read it from user input
        apikey = getpass.getpass("Enter your API key:")

        # Save the env var
        os.environ["RSPY_APIKEY"] = apikey

        # Append it to the ~/.env file, if requested.
        # Don't overwrite the full ~/.env file because it can contain other user info.
        if save_to_env:
            await asyncio.to_thread(_append_apikey_to_env, apikey)
            logger.debug("API key saved to '~/.env'")


@sync_compatible
async def update_prefect_block(block_name: str, add_values: dict | None = None, remove_keys: list | None = None):
    """
    Write a prefect secret block with values, or update it if it already exists.

    Args:
        block_name: Prefect secret block name
        add_values: Key/values to add from the block
        remove_keys: Key/values to remove from the block
    """
    if add_values is None:
        add_values = {}
    if remove_keys is None:
        remove_keys = []

    with lock:
        # Try to read the block, if it exists
        try:
            old_values = (await Secret.load(block_name)).get()
        except ValueError:
            old_values = {}

        # Add new values
        updated_values = old_values | add_values

        # Remove values
        for key in remove_keys:
            updated_values.pop(key, None)

        # Write the block if it didn't exist or if values have changed
        if (not old_values) or (old_values != updated_values):
            await Secret(value=updated_values).save(block_name, overwrite=True)


@sync_compatible
async def init_prefect_blocks():
    """Init prefect blocks and variables from the client environment (= from jupyter)"""

    # In local mode, automatically create prefect blocks and variables.
    # In cluster mode, they have already been created by an admin by using rs-demo/notebooks/init-prefect/ notebooks.
    if LOCAL_MODE:

        #
        # Env vars for all users

        # Get all env var names that start with DASK_GATEWAY_
        regex = re.compile("^DASK_GATEWAY_.*")
        dask_gateway_vars = [v for v in os.environ if regex.match(v)]

        # Copy env vars. They are all mandatory.
        global_env_vars = {}
        for key in [
            "RSPY_LOCAL_MODE",
            "RSPY_PREFECT_URL",
            "PREFECT_BUCKET_NAME",
            "PREFECT_BUCKET_FOLDER",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
            "POSTGRES_PORT",
            "POSTGRES_PI_DB",
            "POSTGRES_HOST",
            *dask_gateway_vars,
            "LOCAL_DASK_USERNAME",
            "LOCAL_DASK_PASSWORD",
        ]:
            global_env_vars[key] = os.environ[key]

        # These ones are used only in cluster mode. In local mode we set empty values.
        for key in [
            "JUPYTERHUB_API_TOKEN",
            "DASK_GATEWAY_ADDRESS",
        ]:
            global_env_vars[key] = ""

        # Save env vars in a secret block for all users
        await update_prefect_block(BLOCK_NAME_ENV_GLOBAL, global_env_vars)

        #
        # Processing storage configuration

        if not await Variable.aget(VAR_NAME_STORAGE_CONFIG):  # if this var doesn't already exist

            # Read config file content
            async with await anyio.open_file(str(CONFIG_DIR / "storage_configuration.json"), encoding="utf-8") as f:

                # Write Prefect variable
                content = await f.read()
                await Variable.aset(VAR_NAME_STORAGE_CONFIG, json.loads(content))

    #
    # Env vars for current user/owner_id

    # In cluster mode, read the API key
    if CLUSTER_MODE:
        await read_apikey()

    # Read env vars that are available from the client env in both local and cluster mode.
    user_env_vars = {}

    # Read optional env vars
    for key in ["RSPY_APIKEY"]:
        if value := os.getenv(key):
            user_env_vars[key] = value

    # These are False by default. Save them only if they are set to True.
    for key in [
        "OTEL_PYTHON_REQUESTS_TRACE_HEADERS",
        "OTEL_PYTHON_REQUESTS_TRACE_BODY",
    ]:
        if env_bool(key, default=False):
            user_env_vars[key] = "1"

    # Save env vars in a secret block for the current user
    await update_prefect_block(format_env_user(BLOCK_NAME_ENV_USER, OWNER_ID), user_env_vars)

    # Now read back the blocks so we are sure our env vars are up-to-date
    await read_prefect_blocks(OWNER_ID)


@sync_compatible
async def save_bucket_credentials(
    osam_client: OsamClient | None = None,
    obs_credentials: dict[str, BucketCredentials] | None = None,
):
    """
    Save bucket credentials in the prefect secret block that contains
    the env variables for the current user/owner_id.

    Args:
        osam_client: Used to read the user's credentials from the OSAM service. They are saved in the env vars:
        osam_client, S3_SECRETKEY, S3_ENDPOINT, S3_REGION
        obs_credentials: Used to save custom bucket credentials. For each dict key "<OBS_ID>", the credentials are
        saved in the env vars: S3_<OBS_ID>_ACCESSKEY, S3_<OBS_ID>_SECRETKEY, S3_<OBS_ID>_ENDPOINT, S3_<OBS_ID>_REGION
    """
    env_vars = {}
    if obs_credentials is None:
        obs_credentials = {}

    # Read the user's credentials from osam
    if osam_client:
        credentials = await osam_client.get_credentials()
        env_vars.update(
            {
                "S3_ACCESSKEY": credentials.access_key,
                "S3_SECRETKEY": credentials.secret_key,
                "S3_ENDPOINT": credentials.endpoint,
                "S3_REGION": credentials.region,
            },
        )

    # Add custom credentials
    for key, credentials in obs_credentials.items():
        key = key.upper()
        env_vars.update(
            {
                f"S3_{key}_ACCESSKEY": credentials.access_key,
                f"S3_{key}_SECRETKEY": credentials.secret_key,
                f"S3_{key}_ENDPOINT": credentials.endpoint,
                f"S3_{key}_REGION": credentials.region,
            },
        )

    # Update the prefect block
    await update_prefect_block(format_env_user(BLOCK_NAME_ENV_USER, OWNER_ID), env_vars)

    # Save the env vars
    os.environ.update(env_vars)


@sync_compatible
async def remove_bucket_credentials(obs_ids: list[str] | str):
    """
    Remove bucket credentials from the prefect secret block that contains
    the env variables for the current user/owner_id.

    Args:
        obs_ids: "<OBS_ID>" keys to remove from the env vars:
        S3_<OBS_ID>_ACCESSKEY, S3_<OBS_ID>_SECRETKEY, S3_<OBS_ID>_ENDPOINT, S3_<OBS_ID>_REGION
    """
    # Convert string to list
    if isinstance(obs_ids, str):
        obs_ids = [obs_ids]

    env_vars = []
    for key in obs_ids:
        key = key.upper()
        env_vars += [f"S3_{key}_ACCESSKEY", f"S3_{key}_SECRETKEY", f"S3_{key}_ENDPOINT", f"S3_{key}_REGION"]

    # Update the prefect block
    await update_prefect_block(format_env_user(BLOCK_NAME_ENV_USER, OWNER_ID), remove_keys=env_vars)

    # NOTE: I'm not sure we should remove the env vars from os.environ, it's risky because if the env vars
    # are also defined in other blocks, then maybe we don't want to remove them from os.environ.


@sync_compatible
async def read_prefect_blocks(any_owner_id: str | None = None):
    """
    Read prefect blocks from the prefect flow and tasks into env vars and global vars.

    Args:
        owner_id: Read prefect blocks for a specific user.
    """

    # Read the env vars for all users
    os.environ.update((await Secret.load(BLOCK_NAME_ENV_GLOBAL)).get())

    # Read the env vars for the given user
    if any_owner_id:
        os.environ.update((await Secret.load(format_env_user(BLOCK_NAME_ENV_USER, any_owner_id))).get())

    # Init the env of the current module from the env vars we have just read
    init_global_env(any_owner_id)


async def read_owner_env_vars(any_owner_id: str) -> dict[str, str]:
    """
    Return the env vars of the Prefect secret block of an owner ('env-vars-<owner>'), without updating os.environ.

    Use it e.g. from a notebook to act as another owner than your login, with its API key ('RSPY_APIKEY') and its
    S3 credentials ('S3_*'), see get_owner_rs_client and s3_upload_from_url.

    Args:
        any_owner_id: Owner of the secret block.
    """
    return (await Secret.load(format_env_user(BLOCK_NAME_ENV_USER, any_owner_id))).get()


async def get_owner_rs_client(any_owner_id: str, rs_server_href: str | None = None) -> RsClient:
    """
    Return a RsClient authenticated with the API key of an owner, read from its Prefect secret block
    ('RSPY_APIKEY' env var of 'env-vars-<owner>'), e.g. to create the collections of this owner, which only it can do.

    Args:
        any_owner_id: Owner of the API key.
        rs_server_href: RS-Server URL. Default: 'RSPY_WEBSITE' env var.
    """
    env_vars = await read_owner_env_vars(any_owner_id)
    return RsClient(
        rs_server_href or os.environ["RSPY_WEBSITE"],
        rs_server_api_key=env_vars["RSPY_APIKEY"],
        owner_id=any_owner_id,
        logger=None,
    )


def flow_run_url(flow_run_id: str | UUID) -> str:
    """Return the URL of a flow run in the Prefect UI, from the 'RSPY_PREFECT_URL' env var."""
    return f"{os.environ['RSPY_PREFECT_URL'].rstrip('/')}/runs/flow-run/{flow_run_id}"


async def wait_flow_run(
    flow_run_id: str | UUID,
    description: str,
    poll_interval: timedelta = timedelta(minutes=1),
) -> FlowRun:
    """
    Wait for the end of a Prefect flow run, log its state changes, and return it.

    Args:
        flow_run_id: ID of the flow run.
        description: Description of the flow run, written in the logs and in the error message.
        poll_interval: Delay between two reads of the flow run state.

    Raises:
        RuntimeError: If the flow run is not completed (failed, crashed, cancelled...).
    """
    state_name = None
    async with get_client() as client:
        while True:
            flow_run = await client.read_flow_run(UUID(str(flow_run_id)))
            if flow_run.state_name != state_name:
                state_name = flow_run.state_name
                logger.info(f"{description}: {state_name}")
            if flow_run.state and flow_run.state.is_final():
                break
            await asyncio.sleep(poll_interval.total_seconds())
    if not (flow_run.state and flow_run.state.is_completed()):
        raise RuntimeError(f"{description} ended in the {state_name!r} state: {flow_run_url(flow_run_id)}")
    return flow_run


def read_artifact(http_session: requests.Session, flow_run_id: str | UUID, artifact_key: str) -> Any:
    """
    Read artifact value.

    Args:
        http_session: HTTP request session
        flow_run_id: Prefect flow run ID
        artifact_key: Artifact key (=name)

    Returns:
        Artifact value
    """
    # See: https://docs.prefect.io/v3/api-ref/rest-api/server/artifacts/read-artifacts
    flow_run_id = str(flow_run_id)
    response = http_session.post(
        f"{os.environ['PREFECT_API_URL']}/artifacts/filter",
        json={
            "artifacts": {
                "operator": "and_",
                "key": {"any_": [artifact_key]},
                "flow_run_id": {"any_": [flow_run_id]},
            },
        },
        timeout=30,
    )
    response.raise_for_status()
    artifacts = response.json()
    if not artifacts:
        raise RuntimeError(f"No artifact found for flow run ID: {flow_run_id!r} and artifact key: {artifact_key!r}")
    return artifacts[0]["data"]


def hack_for_jupyter(func: Callable, *args, **kwargs) -> asyncio.Task:
    """From Jupyter we need this hack to deploy prefect flows"""
    coroutine = run_in_threadpool(func, *args, **kwargs)
    return asyncio.create_task(coroutine)


async def wait_for_deployment(name: str, wait: int | float = 1, max_retry: int = 30):
    """Wait for prefect deployment to be finished."""
    # Taken from prefect/cli/deployment.py::inspect
    retry = 0
    async with get_client() as client:
        while True:
            try:
                await client.read_deployment_by_name(name)
                logger.info(f"Finished deploying prefect flow: {name!r}")
                return
            except ObjectNotFound:
                retry += 1
                if retry >= max_retry:
                    raise
                logger.info(f"Wait for deployment of prefect flow: {name!r} ...")
                await asyncio.sleep(wait)


#
# Utility functions for s3 bucket operations.


def get_s3_bucket(s3_path: str) -> tuple[S3Bucket, str]:
    """
    Return a prefect S3 bucket object and S3 "object name" (= S3 path without s3://bucket-name)
    from the given S3 path.
    We use the prefect higher-level functions instead of those from boto3.
    """

    # Remove the s3:// prefix and split by /
    split = s3_path.removeprefix("s3").removeprefix("S3").strip(":/").split("/")

    # Filter empty elements (if we had double //)
    split = list(filter(None, split))

    if not split:
        raise ValueError(f"Invalid S3 path: {s3_path!r}")

    bucket_name = split[0]
    object_name = "/".join(split[1:])

    # Try to return an existing bucket object
    try:
        return S3_BUCKETS[bucket_name], object_name

    # Else create a new one
    except KeyError:
        aws_credentials = AwsCredentials(
            aws_access_key_id=os.environ["S3_ACCESSKEY"],
            aws_secret_access_key=SecretStr(os.environ["S3_SECRETKEY"]),
            region_name=os.environ["S3_REGION"],
            aws_client_parameters=AwsClientParameters(endpoint_url=os.environ["S3_ENDPOINT"]),
        )
        s3_bucket = S3Bucket(
            bucket_name=bucket_name,
            credentials=aws_credentials,
            bucket_folder="",  # no prefixed folder
        )
        S3_BUCKETS[bucket_name] = s3_bucket
        return s3_bucket, object_name


@sync_compatible
async def get_share_bucket(sub_folder: str = "") -> tuple[S3Bucket, str]:
    """
    Get the prefect share bucket folder.

    Args:
        sub_folder: subfolder to use in the bucket. If empty, use the default folder and secret block.
        Else use a specific secret block. WARNING: this only works in a single-threaded environment
        else these specific secret blocks may overwrite each other.

    Returns:
        The prefect block for the share bucket and the block name.
    """

    # Use the default secret block for the default folder
    if not sub_folder:
        block_name = BLOCK_NAME_SHARE_BUCKET_GLOBAL

        # Try to read and return the prefect block, if it already exists.
        try:
            return await S3Bucket.load(block_name), block_name

        # If it doesn't exist yet, create and return it
        except ValueError:
            pass

    # Use a specific block for the current user. Always overwrite it, because the subfolder may have changed.
    else:
        block_name = format_env_user(BLOCK_NAME_SHARE_BUCKET_USER, OWNER_ID)  # type: ignore

    # Read the prefect blocks that contain the S3 authentication
    bucket_name = os.environ["PREFECT_BUCKET_NAME"]
    bucket_folder = os.environ["PREFECT_BUCKET_FOLDER"]

    if sub_folder:
        bucket_folder = os.path.join(bucket_folder, sub_folder)

    # Get a s3 bucket object from its name
    generic_bucket, _ = get_s3_bucket(bucket_name)

    # Create a new object with the same credentials and a prefixed folder
    share_bucket = S3Bucket(
        bucket_name=bucket_name,
        bucket_folder=bucket_folder,
        credentials=generic_bucket.credentials,
    )

    # Save it as a prefect block and return it
    await share_bucket.save(block_name, overwrite=True)
    return share_bucket, block_name


@sync_compatible
async def s3_upload_file(
    from_path: str | Path,
    s3_path: str,
    **upload_kwargs: dict[str, Any],
) -> str:
    """See: S3Bucket.upload_from_path"""
    s3_bucket, to_path = get_s3_bucket(s3_path)
    return await s3_bucket.aupload_from_path(from_path, to_path, **upload_kwargs)


async def s3_upload_bytes(data: bytes, s3_path: str, **upload_kwargs: dict[str, Any]) -> str:
    """Upload in-memory bytes straight to the S3 bucket, without writing a temporary file."""
    s3_bucket, to_path = get_s3_bucket(s3_path)
    return await s3_bucket.aupload_from_file_object(io.BytesIO(data), to_path, **upload_kwargs)


def s3_upload_from_url(  # pylint: disable=too-many-arguments
    url: str,
    s3_path: str,
    *,
    s3_env: dict[str, str] | None = None,
    content_type: str | None = None,
    expected_bucket_owner: str | None = None,
    timeout: int = 300,
) -> int:
    """
    Stream a file from a HTTP server to a S3 bucket, without writing it on the disk, and return its size.

    Use it to publish in the catalog a file that is not available in a STAC catalog, so that cannot be staged,
    only by a HTTP link.

    Args:
        url: URL of the file.
        s3_path: S3 path of the uploaded file: s3://<bucket>/<key>
        s3_env: S3 credentials: 'S3_ENDPOINT', 'S3_ACCESSKEY', 'S3_SECRETKEY' and 'S3_REGION' values, e.g. those of
            another owner read with read_owner_env_vars. Default: the env vars.
        content_type: Content type of the uploaded file.
        expected_bucket_owner: Expected owner (account ID) of the bucket, checked by the object storage.
        timeout: Timeout of the HTTP request, in seconds.

    Returns:
        The size of the uploaded file, in bytes.
    """
    s3_env = s3_env if s3_env is not None else dict(os.environ)
    bucket, _, key = s3_path.removeprefix("s3://").removeprefix("S3://").partition("/")
    if not bucket or not key:
        raise ValueError(f"Invalid S3 path: {s3_path!r}")
    s3_client = boto3.client(
        "s3",
        endpoint_url=s3_env["S3_ENDPOINT"],
        aws_access_key_id=s3_env["S3_ACCESSKEY"],
        aws_secret_access_key=s3_env["S3_SECRETKEY"],
        region_name=s3_env["S3_REGION"],
        config=Config(signature_version="s3v4"),
    )
    bucket_owner = {"ExpectedBucketOwner": expected_bucket_owner} if expected_bucket_owner else {}
    extra_args = {**bucket_owner, **({"ContentType": content_type} if content_type else {})}

    logger.info(f"Upload {url} to {s3_path}")
    with requests.get(url, stream=True, timeout=timeout) as response:
        response.raise_for_status()
        # Decompress the content if the server compressed it (Content-Encoding)
        response.raw.decode_content = True
        s3_client.upload_fileobj(response.raw, bucket, key, ExtraArgs=extra_args or None)
    size = s3_client.head_object(Bucket=bucket, Key=key, **bucket_owner)["ContentLength"]
    logger.info(f"Uploaded {size} bytes to {s3_path}")
    return size


@sync_compatible
async def s3_read_bytes(s3_path: str) -> bytes:
    """Read an object's bytes straight from the S3 bucket, without a temporary file."""
    s3_bucket, from_path = get_s3_bucket(s3_path)
    return await s3_bucket.aread_path(from_path)


@sync_compatible
async def s3_upload_empty_file(
    s3_path: str,
    **upload_kwargs: dict[str, Any],
) -> str:
    """Upload an empty temp file to the S3 bucket."""
    # Add contents to the file or boto3 has a strange behavior after uploading an empty file
    return await s3_upload_bytes(b"empty", s3_path, **upload_kwargs)


@sync_compatible
async def s3_upload_dir(
    from_folder: str | Path,
    s3_path: str,
    max_concurrency: int | None = None,
    **upload_kwargs: dict[str, Any],
) -> str | None:
    """
    See: S3Bucket.upload_from_folder

    Uploads files *within* a folder (excluding the folder itself) to the object storage service folder.
    """
    s3_bucket, to_path = get_s3_bucket(s3_path)
    logger.debug(f"Uploading folder {from_folder} to {s3_path}")

    # Keep the Prefect implementation as the default for backwards
    # compatibility. The bounded implementation is useful for Zarr stores:
    # it avoids one INFO log per chunk and prevents creating an unbounded
    # number of upload coroutines at once.
    if max_concurrency is None:
        return await s3_bucket.aupload_from_folder(from_folder, to_path, **upload_kwargs)
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be greater than zero")

    source = Path(from_folder)
    files = [path for path in source.rglob("*") if path.is_file()]
    if not files:
        logger.warning(f"No files were uploaded from {str(source)!r}.")
        return to_path

    bucket_folder = s3_bucket._join_bucket_folder(to_path)  # pylint: disable=protected-access
    client = s3_bucket.credentials.get_s3_client()
    queue: asyncio.Queue[Path] = asyncio.Queue()
    for path in files:
        queue.put_nowait(path)

    async def upload_worker() -> None:
        while True:
            try:
                from_path = queue.get_nowait()
            except asyncio.QueueEmpty:
                return

            bucket_path = (Path(bucket_folder) / from_path.relative_to(source)).as_posix()
            await asyncio.to_thread(
                client.upload_file,
                Filename=str(from_path),
                Bucket=s3_bucket.bucket_name,
                Key=bucket_path,
                **upload_kwargs,
            )

    worker_count = min(max_concurrency, len(files))
    await asyncio.gather(*(upload_worker() for _ in range(worker_count)))
    logger.info(
        "Uploaded %d files from %r to bucket %r path %r with concurrency=%d",
        len(files),
        str(source),
        s3_bucket.bucket_name,
        bucket_folder,
        worker_count,
    )
    return to_path


@sync_compatible
async def s3_download_file(
    s3_path: str,
    to_path: str | Path | None,
    **download_kwargs: dict[str, Any],
) -> Path:
    """See: S3Bucket.download_object_to_path"""
    s3_bucket, from_path = get_s3_bucket(s3_path)
    return await s3_bucket.adownload_object_to_path(from_path, to_path, **download_kwargs)


@sync_compatible
async def s3_download_dir(
    s3_path: str,
    local_path: str | None = None,
) -> None:
    """See: S3Bucket.get_directory"""
    s3_bucket, from_path = get_s3_bucket(s3_path)
    await s3_bucket.aget_directory(from_path, local_path)


@sync_compatible
async def s3_copy_from_s3(from_s3_path: str, to_s3_path: str) -> None:
    """Copy all objects found from one s3 path to another s3 path."""
    from_bucket, from_prefix = get_s3_bucket(from_s3_path)
    _, to_prefix = get_s3_bucket(to_s3_path)
    s3_client = from_bucket._get_s3_client()  # pylint: disable=protected-access
    bucket_name = from_bucket.bucket_name
    objects = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=from_prefix)
    logger.info(f"Starting the copy from {from_s3_path} to {to_s3_path}")
    if "Contents" in objects:
        for obj in objects["Contents"]:
            src_key = obj["Key"]
            dst_key = src_key.replace(from_prefix, to_prefix, 1)
            copy_source = {"Bucket": bucket_name, "Key": src_key}
            s3_client.copy_object(CopySource=copy_source, Bucket=bucket_name, Key=dst_key)
    logger.info(f"Copied files from {from_s3_path} to {to_s3_path}")


def s3_delete(s3_prefix: str, log: bool = False):
    """Remove all files from S3 bucket with the given prefix, using low-level client."""
    s3_bucket, prefix = get_s3_bucket(s3_prefix)
    objects = s3_bucket._get_bucket_resource().objects  # pylint: disable=protected-access

    # objects.filter(Prefix=prefix) makes a recursive search and returns only files, not folders.
    # If we want to delete a file, call the filter and only keep the exact matches.
    try_file = [obj.key for obj in objects.filter(Prefix=prefix)]
    if prefix in try_file:
        objects_to_delete = [{"Key": prefix}]

    # If we want to delete a folder, make sure the prefix ends by /, call the filter and keep everything
    else:
        objects_to_delete = [{"Key": obj.key} for obj in objects.filter(Prefix=prefix.rstrip("/") + "/")]

    if not objects_to_delete:
        return

    s3_client = s3_bucket._get_s3_client()  # pylint: disable=protected-access
    endpoint_url = s3_bucket.credentials.aws_client_parameters.endpoint_url

    if log:
        keys = [f"s3://{s3_bucket.bucket_name}/{o.get('Key')}" for o in objects_to_delete]
        s3_bucket.logger.info(
            f"Delete from {endpoint_url!r}: {json.dumps(keys, indent=2)}",  # nosec hardcoded_sql_expressions
        )

    # Split the list of objects to delete
    chunk_size = 1000
    for i in range(0, len(objects_to_delete), chunk_size):
        s3_client.delete_objects(
            Bucket=s3_bucket.bucket_name,
            Delete={"Objects": objects_to_delete[i : i + chunk_size], "Quiet": True},  # noqa: E203
        )


async def upload_payload_bytes(data: bytes, payload_path: str, **upload_kwargs: dict[str, Any]):
    """Upload in-memory bytes to either S3 bucket or local file.

    Args:
        data: The data to upload as bytes
        payload_path: Destination path (S3 path starting with s3:// or local file path)
        upload_kwargs: Additional keyword arguments for S3 upload

    Returns:
        The payload_path that was written to
    """
    if payload_path.startswith(("s3://", "S3://")):
        # Handle S3 path
        await s3_upload_bytes(data, payload_path, **upload_kwargs)
    else:
        # Handle local file path
        # Ensure the directory exists
        os.makedirs(os.path.dirname(payload_path), exist_ok=True)
        # Write the data to the local file using async file I/O
        async with await anyio.open_file(payload_path, "wb") as f:
            await f.write(data)


def delete_payload_file(payload_path: str, log: bool = False) -> None:
    """Delete either an S3 object or a local file.

    Args:
        payload_path: Path to delete (S3 path starting with s3:// or local file path)
        log: Whether to log the deletion (for S3 paths only)
    """
    if payload_path.startswith(("s3://", "S3://")):
        # Handle S3 path
        s3_delete(payload_path, log=log)
    else:
        # Handle local file path
        try:
            if log:
                logger.info(f"Deleting local file: {payload_path}")
            os.remove(payload_path)
            if log:
                logger.info(f"Deleted local file: {payload_path}")
        except FileNotFoundError:
            # File already deleted, ignore
            pass
