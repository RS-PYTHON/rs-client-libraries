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

"""
Check, before running a DPR processor, that it can read its inputs and ADFs and write its outputs and temporary
files, on S3 and on the shared disks.

The S3 checks use the credentials and the endpoint given to the processor in the payload for each product, or the
S3 credentials of the flow if the payload has none for the product. The shared disks are checked from the flow, they
must be mounted at the same paths in the flow and on the Dask workers.
"""

import os
import posixpath
from dataclasses import dataclass
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

from rs_workflows.payload_template import PayloadSchema, StoreParams
from rs_workflows.utils.prefect import get_logger

# Error codes of a missing bucket
MISSING_BUCKET_CODES = ("404", "NoSuchBucket")

# Error codes of a forbidden access
FORBIDDEN_CODES = ("403", "AccessDenied", "Forbidden")

# Metadata files that exist in a Zarr product folder (v3, then v2)
ZARR_METADATA_FILES = ("zarr.json", ".zgroup", ".zmetadata")

# Key, under the path of an output, of the multipart upload started then aborted to check its write access
WRITE_CHECK_KEY = ".rspy-write-check"


@dataclass(frozen=True)
class S3Access:
    """Credentials and endpoint used to access S3"""

    key: str
    secret: str
    endpoint_url: str | None
    region_name: str | None

    @classmethod
    def from_store_params(cls, store_params: StoreParams | None) -> "S3Access":
        """Return the access of the payload store params, or the S3 access of the flow if there is none."""
        options = store_params.storage_options if store_params else None
        if options is None:
            return cls(
                key=os.environ["S3_ACCESSKEY"],
                secret=os.environ["S3_SECRETKEY"],
                endpoint_url=os.environ.get("S3_ENDPOINT"),
                region_name=os.environ.get("S3_REGION"),
            )
        endpoint_url = options.client_kwargs.get("endpoint_url")
        region_name = options.client_kwargs.get("region_name")
        return cls(
            key=options.key.get_secret_value(),
            secret=options.secret.get_secret_value(),
            endpoint_url=endpoint_url.get_secret_value() if endpoint_url else None,
            region_name=region_name.get_secret_value() if region_name else None,
        )

    def client(self):
        """Return a boto3 S3 client for this access"""
        return boto3.client(
            "s3",
            aws_access_key_id=self.key,
            aws_secret_access_key=self.secret,
            endpoint_url=self.endpoint_url,
            region_name=self.region_name,
        )


def _split_s3_path(path: str) -> tuple[str, str]:
    """Return the bucket and the key of an S3 path"""
    parsed = urlparse(path)
    return parsed.netloc, parsed.path.lstrip("/")


def _error_code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


def _check_read(client, path: str) -> str | None:  # pylint: disable=too-many-return-statements
    """
    Check that the object(s) of an S3 path can be read: the first object of its folder, else the object of its key.

    If the listing is forbidden, the processor can only read a file or a Zarr product, from its metadata: so the
    object of the key is read, else the metadata of the Zarr product.

    Returns:
        The problem, or None if they can be read.
    """
    bucket, key = _split_s3_path(path)
    key = key.rstrip("/")
    listing_error = None
    try:
        # List the folder itself, not the other products that start with the same name (e.g. item.zarr.zip)
        contents = client.list_objects_v2(Bucket=bucket, Prefix=f"{key}/", MaxKeys=1).get("Contents", [])
    except ClientError as error:
        if _error_code(error) in MISSING_BUCKET_CODES:
            return f"the bucket {bucket!r} doesn't exist"
        if _error_code(error) not in FORBIDDEN_CODES:
            return f"can't list the objects under {path!r}: {error}"
        listing_error = error
        contents = []

    candidates = [obj["Key"] for obj in contents] or [key]
    if listing_error is not None:
        candidates += [posixpath.join(key, name) for name in ZARR_METADATA_FILES]
    for candidate in candidates:
        try:
            # HeadObject needs the same permission as GetObject
            client.head_object(Bucket=bucket, Key=candidate)
            return None
        except ClientError as error:
            if _error_code(error) not in ("404", "NoSuchKey"):
                return f"can't read {path!r}: {error}"

    if listing_error is not None:
        return f"no object found at {path!r}, and the objects under it can't be listed: {listing_error}"
    return f"no object found at {path!r}"


def _check_write(client, path: str) -> tuple[str | None, str | None]:
    """
    Check that an S3 output path can be written, without writing any object: a multipart upload is started under
    the path, which needs the same permission as writing an object (s3:PutObject), then aborted.

    Returns:
        The problem, or None if it can be written, and a warning if the multipart upload couldn't be aborted.
    """
    bucket, key = _split_s3_path(path)
    check_key = posixpath.join(key.rstrip("/"), WRITE_CHECK_KEY)
    try:
        upload_id = client.create_multipart_upload(Bucket=bucket, Key=check_key)["UploadId"]
    except ClientError as error:
        if _error_code(error) in MISSING_BUCKET_CODES:
            return f"the bucket {bucket!r} doesn't exist", None
        return f"can't write {path!r}: {error}", None
    try:
        client.abort_multipart_upload(Bucket=bucket, Key=check_key, UploadId=upload_id)
    except ClientError as error:
        return None, (
            f"the multipart upload {upload_id!r} of 's3://{bucket}/{check_key}' that checks the write access "
            f"couldn't be aborted, it doesn't create any object: {error}"
        )
    return None, None


def _is_s3(path) -> bool:
    return isinstance(path, str) and path.lower().startswith("s3://")


def _is_disk(path) -> bool:
    """Return True for a path on a disk: an absolute path without URL scheme (not s3://, https://...)"""
    return isinstance(path, str) and os.path.isabs(path) and not urlparse(path).scheme


def _check_disk_read(path: str) -> str | None:
    """Check that a file or folder of a disk can be read. Return the problem, or None if it can be read."""
    if not os.path.exists(path):
        return f"no file or folder found at {path!r}"
    # The content of a folder can be listed and read only with the execute permission
    mode = os.R_OK | os.X_OK if os.path.isdir(path) else os.R_OK
    if not os.access(path, mode):
        return f"can't read {path!r}"
    return None


def _check_disk_write(path: str) -> str | None:
    """
    Check that a file or folder of a disk can be written: in the path itself if it is an existing folder, else in
    its closest existing parent folder, where the processor creates it.

    Returns:
        The problem, or None if it can be written.
    """
    folder = path
    while not os.path.exists(folder):
        folder = os.path.dirname(folder)
    if not os.path.isdir(folder):
        return f"can't write {path!r}: {folder!r} is not a folder"
    if not os.access(folder, os.W_OK | os.X_OK):
        return f"can't write {path!r}: the folder {folder!r} isn't writable (is the shared disk mounted?)"
    return None


def _disk_paths(payload: PayloadSchema) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """Return the (name, path) of the disk paths to read and to write in the payload"""
    to_read: list[tuple[str, str]] = []
    to_write: list[tuple[str, str]] = []
    if payload.io is not None:
        to_read += [(product.id, product.path) for product in payload.io.input_products]
        to_read += [(adf.id, adf.path) for adf in payload.io.adfs if isinstance(adf.path, str)]
        to_write += [(product.id, product.path) for product in payload.io.output_products]
    if payload.general_configuration is not None:
        to_write.append(("temporary__folder", payload.general_configuration.temporary__folder or ""))
    for step in payload.workflow or []:
        to_write.append((f"{step.name}.temporary_path", str((step.parameters or {}).get("temporary_path", ""))))
    return [entry for entry in to_read if _is_disk(entry[1])], [entry for entry in to_write if _is_disk(entry[1])]


def _check_s3(payload: PayloadSchema, logger) -> list[str]:
    """Check the S3 access of the payload. Return the problems found."""
    if payload.io is None:
        return []
    # (product id, path, access) to read and to write
    to_read = [
        (product.id, product.path, S3Access.from_store_params(product.reader_params))
        for product in payload.io.input_products
        if _is_s3(product.path)
    ] + [
        (adf.id, str(adf.path), S3Access.from_store_params(adf.adf_params))
        for adf in payload.io.adfs
        if _is_s3(adf.path)
    ]
    to_write = [
        (product.id, product.path, S3Access.from_store_params(product.writer_params))
        for product in payload.io.output_products
        if _is_s3(product.path)
    ]
    if not to_read and not to_write:
        return []
    logger.info(
        f"Checking the S3 read access of {[entry[0] for entry in to_read]} "
        f"and the S3 write access of {[entry[0] for entry in to_write]}",
    )
    clients: dict[S3Access, object] = {}

    def client_of(access: S3Access):
        if access not in clients:
            clients[access] = access.client()
        return clients[access]

    problems: list[str] = []
    for product_id, path, access in to_read:
        if problem := _check_read(client_of(access), path):
            problems.append(f"{product_id}: {problem}")
    for product_id, path, access in to_write:
        problem, warning = _check_write(client_of(access), path)
        if problem:
            problems.append(f"{product_id}: {problem}")
        if warning:
            logger.warning(f"{product_id}: {warning}")
    return problems


def _check_disks(payload: PayloadSchema, logger) -> list[str]:
    """Check the shared disk access of the payload. Return the problems found."""
    to_read, to_write = _disk_paths(payload)
    if not to_read and not to_write:
        return []
    logger.info(
        f"Checking the disk read access of {[entry[0] for entry in to_read]} "
        f"and the disk write access of {[entry[0] for entry in to_write]}",
    )
    problems = [f"{name}: {problem}" for name, path in to_read if (problem := _check_disk_read(path))]
    problems += [f"{name}: {problem}" for name, path in to_write if (problem := _check_disk_write(path))]
    return problems


def check_storage_access(payload: PayloadSchema) -> None:
    """
    Check that the processor can read its inputs and ADFs, and write its outputs and temporary files, on S3 and on
    the shared disks, so that an access problem fails the flow before the processing and not after it.

    The other paths (URL with secrets, e.g. the DEM) are not checked.

    Raises:
        RuntimeError: With all the access problems found.
    """
    logger = get_logger()
    problems = _check_s3(payload, logger) + _check_disks(payload, logger)
    if problems:
        raise RuntimeError("The processor can't access its products:\n- " + "\n- ".join(problems))
    logger.info("✅ The processor can read its inputs and ADFs and write its outputs and temporary files")
