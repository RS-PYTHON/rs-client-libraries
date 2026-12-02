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
"""Tests of the storage access check of the DPR payloads"""

import os
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError
from pydantic import SecretStr

from rs_workflows.payload_template import (
    AdfConfig,
    GeneralConfiguration,
    InputProduct,
    IOConfig,
    OutputProduct,
    PayloadSchema,
    StorageOptions,
    StoreParams,
    WorkflowStep,
)
from rs_workflows.storage_access_check import S3Access, check_storage_access

from .conftest import MOCKED_BUCKET, S3_ACCESSKEY, S3_ENDPOINT, S3_REGION, S3_SECRETKEY


def _payload(inputs=(), adfs=(), outputs=()) -> PayloadSchema:
    return PayloadSchema(
        workflow=[],
        io=IOConfig(
            input_products=[InputProduct(id=pid, path=path, engine="cpm_zarr") for pid, path in inputs],
            adfs=[AdfConfig(id=pid, path=path) for pid, path in adfs],
            output_products=[OutputProduct(id=pid, path=path, engine="cpm_zarr") for pid, path in outputs],
        ),
    )


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "operation")


def test_s3_access_from_store_params(mocked_s3):  # pylint: disable=unused-argument
    """The access of the payload store params is used, else the S3 access of the flow."""
    store_params = StoreParams(
        storage_options=StorageOptions(
            name="s3",
            key=SecretStr("key"),
            secret=SecretStr("secret"),
            client_kwargs={"endpoint_url": SecretStr("https://endpoint"), "region_name": SecretStr("region")},
        ),
    )
    assert S3Access.from_store_params(store_params) == S3Access("key", "secret", "https://endpoint", "region")
    assert S3Access.from_store_params(None) == S3Access(S3_ACCESSKEY, S3_SECRETKEY, S3_ENDPOINT, S3_REGION)


def test_check_storage_access_granted(mocked_s3, tmp_path):
    """The inputs and ADFs can be read, the outputs written, and nothing is written by the check."""
    mocked_s3.put_object(Bucket=MOCKED_BUCKET, Key="owner/in/item.zarr/zarr.json", Body=b"{}")
    mocked_s3.put_object(Bucket=MOCKED_BUCKET, Key="owner/adf/file.EOF", Body=b"")
    payload = _payload(
        inputs=[("in", f"s3://{MOCKED_BUCKET}/owner/in/item.zarr")],
        adfs=[("adf", f"s3://{MOCKED_BUCKET}/owner/adf/file.EOF"), ("dem", SecretStr("https://key@host/dem.zarr"))],
        outputs=[("out", f"s3://{MOCKED_BUCKET}/owner/out/uuid.zarr"), ("disk", str(tmp_path / "run" / "disk.zarr"))],
    )

    check_storage_access(payload)

    keys = [obj["Key"] for obj in mocked_s3.list_objects_v2(Bucket=MOCKED_BUCKET)["Contents"]]
    assert sorted(keys) == ["owner/adf/file.EOF", "owner/in/item.zarr/zarr.json"]
    assert not mocked_s3.list_multipart_uploads(Bucket=MOCKED_BUCKET).get("Uploads")


def test_check_storage_access_missing(mocked_s3):
    """The missing buckets and inputs are all reported, even if other products start with the same name."""
    mocked_s3.put_object(Bucket=MOCKED_BUCKET, Key="owner/in/missing.zarr.zip", Body=b"")
    payload = _payload(
        inputs=[("in", f"s3://{MOCKED_BUCKET}/owner/in/missing.zarr"), ("in2", "s3://missing-bucket/item.zarr")],
        outputs=[("out", "s3://missing-out-bucket/owner/out/uuid.zarr")],
    )

    with pytest.raises(RuntimeError) as error:
        check_storage_access(payload)

    assert str(error.value).splitlines()[1:] == [
        f"- in: no object found at 's3://{MOCKED_BUCKET}/owner/in/missing.zarr'",
        "- in2: the bucket 'missing-bucket' doesn't exist",
        "- out: the bucket 'missing-out-bucket' doesn't exist",
    ]


def test_check_storage_access_denied(mocker):
    """The products that can't be read or written are reported."""
    client = Mock()
    client.list_objects_v2.side_effect = _client_error("AccessDenied")
    client.head_object.side_effect = _client_error("403")
    client.create_multipart_upload.side_effect = _client_error("AccessDenied")
    mocker.patch.object(S3Access, "client", return_value=client)
    mocker.patch.dict("os.environ", {"S3_ACCESSKEY": "key", "S3_SECRETKEY": "secret"})

    with pytest.raises(RuntimeError, match="(?s)in: can't read .*out: can't write"):
        check_storage_access(
            _payload(inputs=[("in", "s3://bucket/in.zarr")], outputs=[("out", "s3://bucket/o/1.zarr")]),
        )


def test_check_storage_access_write_check_not_aborted(mocker):
    """An output whose check upload can't be aborted is writable: only a warning is logged."""
    client = Mock()
    client.create_multipart_upload.return_value = {"UploadId": "upload-id"}
    client.abort_multipart_upload.side_effect = _client_error("AccessDenied")
    mocker.patch.object(S3Access, "client", return_value=client)
    mocker.patch.dict("os.environ", {"S3_ACCESSKEY": "key", "S3_SECRETKEY": "secret"})
    warning = mocker.patch("rs_workflows.storage_access_check.get_logger").return_value.warning

    check_storage_access(_payload(outputs=[("out", "s3://bucket/owner/coll/1.zarr")]))

    client.create_multipart_upload.assert_called_once_with(Bucket="bucket", Key="owner/coll/1.zarr/.rspy-write-check")
    client.put_object.assert_not_called()
    warning.assert_called_once()


@pytest.mark.parametrize(
    "found_key",
    ["owner/in/item.zarr", "owner/in/item.zarr/zarr.json", "owner/in/item.zarr/.zgroup", None],
)
def test_check_storage_access_listing_forbidden(mocker, found_key):
    """
    Without the listing permission, the processor can only read a file or a Zarr product from its metadata: the
    input is readable if one of them is found, else the check fails.
    """

    def head_object(**kwargs):
        if kwargs["Key"] != found_key:
            raise _client_error("404")
        return {}

    client = Mock()
    client.list_objects_v2.side_effect = _client_error("AccessDenied")
    client.head_object.side_effect = head_object
    mocker.patch.object(S3Access, "client", return_value=client)
    mocker.patch.dict("os.environ", {"S3_ACCESSKEY": "key", "S3_SECRETKEY": "secret"})
    payload = _payload(inputs=[("in", "s3://bucket/owner/in/item.zarr")])

    if found_key:
        check_storage_access(payload)
    else:
        with pytest.raises(RuntimeError, match="no object found at .* can't be listed"):
            check_storage_access(payload)


def test_check_storage_access_file(mocked_s3):
    """An input file is read from its key."""
    mocked_s3.put_object(Bucket=MOCKED_BUCKET, Key="owner/adf/file.EOF", Body=b"")
    check_storage_access(_payload(adfs=[("adf", f"s3://{MOCKED_BUCKET}/owner/adf/file.EOF")]))


def test_check_storage_access_disks(tmp_path):
    """The disk inputs are read, the disk outputs and temporary folders are written where they will be created."""
    (tmp_path / "in.zarr").mkdir()
    (tmp_path / "adf.EOF").write_text("")
    payload = _payload(
        inputs=[("in", str(tmp_path / "in.zarr"))],
        adfs=[("adf", str(tmp_path / "adf.EOF"))],
        outputs=[("internal", str(tmp_path / "run-id" / "internal.zarr"))],
    )
    payload.general_configuration = GeneralConfiguration(temporary__folder=str(tmp_path))
    payload.workflow = [WorkflowStep(name="Unit.1", parameters={"temporary_path": str(tmp_path / "tmp")})]

    check_storage_access(payload)


def test_check_storage_access_disks_problems(tmp_path, mocker):
    """The missing inputs, and the paths that can't be read or written, are all reported."""
    (tmp_path / "unreadable").mkdir()
    (tmp_path / "readonly").mkdir()
    (tmp_path / "file").write_text("")
    forbidden = {str(tmp_path / "unreadable"), str(tmp_path / "readonly")}
    real_access = os.access
    mocker.patch(
        "rs_workflows.storage_access_check.os.access",
        side_effect=lambda path, mode: str(path) not in forbidden and real_access(path, mode),
    )
    payload = _payload(
        inputs=[("missing", str(tmp_path / "missing.zarr")), ("unreadable", str(tmp_path / "unreadable"))],
        outputs=[("readonly", str(tmp_path / "readonly" / "run" / "out.zarr"))],
    )
    payload.workflow = [WorkflowStep(name="Unit.1", parameters={"temporary_path": str(tmp_path / "file" / "tmp")})]

    with pytest.raises(RuntimeError) as error:
        check_storage_access(payload)

    assert str(error.value).splitlines()[1:] == [
        f"- missing: no file or folder found at '{tmp_path}/missing.zarr'",
        f"- unreadable: can't read '{tmp_path}/unreadable'",
        f"- readonly: can't write '{tmp_path}/readonly/run/out.zarr': the folder '{tmp_path}/readonly' isn't "
        "writable (is the shared disk mounted?)",
        f"- Unit.1.temporary_path: can't write '{tmp_path}/file/tmp': '{tmp_path}/file' is not a folder",
    ]
