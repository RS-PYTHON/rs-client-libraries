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

"""Unit tests for shared workflow utilities."""

# pylint: disable=redefined-outer-name,unused-argument

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from pystac import Asset, Item, ItemCollection

from rs_workflows.utils import utils as workflow_utils


@pytest.fixture
def mock_workflow_utils_logger(monkeypatch, mocker):
    """Replace Prefect run logger with a plain mock."""
    logger = mocker.Mock()
    monkeypatch.setattr(workflow_utils, "get_logger", lambda: logger)
    return logger


@pytest.mark.asyncio
async def test_process_asset_zip(monkeypatch, mock_workflow_utils_logger):
    """Test ZIP assets use ZIP extraction path and return normalized prefix."""
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()
    extract_tar_mock = MagicMock()

    def fake_extract_zip(_zip_path, extract_to):
        file_path = Path(extract_to) / "file"
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_text("content")

    extract_zip_mock = MagicMock(side_effect=fake_extract_zip)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "extract_tar", extract_tar_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(workflow_utils, "get_upload_prefix", MagicMock(return_value="s3://bucket/path/"))

    result = await workflow_utils.process_asset("s3://bucket/path/data.zip", "data.zip")

    assert result == "s3://bucket/path/file"
    download_target = Path(download_mock.await_args_list[0].args[1])
    assert download_target.name == "archive.zip"
    extract_zip_mock.assert_called_once()
    extract_tar_mock.assert_not_called()
    delete_mock.assert_called_once_with("s3://bucket/path/data.zip")
    upload_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_asset_tar(monkeypatch, mock_workflow_utils_logger):
    """Test TAR-like assets return a concrete extracted file href."""
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()
    extract_zip_mock = MagicMock()

    def fake_extract_tar(_file_path, extract_to):
        (Path(extract_to) / "file1").write_text("one")
        (Path(extract_to) / "file2").write_text("two")

    extract_tar_mock = MagicMock(side_effect=fake_extract_tar)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "extract_tar", extract_tar_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=1))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(workflow_utils, "get_upload_prefix", MagicMock(return_value="s3://bucket/path/data/"))

    result = await workflow_utils.process_asset("s3://bucket/path/data.tar/file.tar", "file.tar")

    assert result == "s3://bucket/path/data/file1"
    download_target = Path(download_mock.await_args_list[0].args[1])
    assert download_target.name == "file.tar"
    extract_tar_mock.assert_called_once()
    extract_zip_mock.assert_not_called()
    delete_mock.assert_called_once_with("s3://bucket/path/data.tar/file.tar")
    upload_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_asset_returns_concrete_extracted_file_when_multiple_files_exist(
    monkeypatch,
    mock_workflow_utils_logger,
):
    """Test normalized assets return a concrete extracted file href when multiple files exist."""
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()

    def fake_extract_zip(_zip_path, extract_to):
        (Path(extract_to) / "manifest.safe").write_text("meta")
        (Path(extract_to) / "S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732.EOF").write_text(
            "payload-content",
        )

    extract_zip_mock = MagicMock(side_effect=fake_extract_zip)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(
        workflow_utils,
        "get_upload_prefix",
        MagicMock(
            return_value=(
                "s3://bucket/path/" "S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732/"
            ),
        ),
    )

    result = await workflow_utils.process_asset(
        "s3://bucket/path/S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732.zip",
        "S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732.zip",
    )

    assert result == (
        "s3://bucket/path/S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732/"
        "S1A_OPER_AUX_PREORB_OPOD_20240527T062732_V20240527T062732_20240527T062732.EOF"
    )
    delete_mock.assert_called_once()
    upload_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_asset_returns_concrete_extracted_file_for_sen3_payload(
    monkeypatch,
    mock_workflow_utils_logger,
):
    """Test normalized `.SEN3` products return a concrete extracted file href."""
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()

    product_name = "S3A_AX___OSF_AX_20160216T192404_99991231T235959_20250724T075944___________________EUM_O_AL_001.SEN3"

    def fake_extract_zip(_zip_path, extract_to):
        product_dir = Path(extract_to) / product_name
        product_dir.mkdir(parents=True, exist_ok=True)
        (product_dir / "xfdumanifest.xml").write_text("meta")
        (product_dir / f"{product_name}.nc").write_text("payload-content")

    extract_zip_mock = MagicMock(side_effect=fake_extract_zip)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(
        workflow_utils,
        "normalize_extract_dir",
        MagicMock(side_effect=lambda path: next(path.iterdir())),
    )
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(
        workflow_utils,
        "get_upload_prefix",
        MagicMock(return_value=f"s3://bucket/path/{product_name}/"),
    )

    result = await workflow_utils.process_asset(
        f"s3://bucket/path/{product_name}.zip",
        f"{product_name}.zip",
        use_extension=True,
    )

    assert result == f"s3://bucket/path/{product_name}.SEN3/{product_name}.nc"
    assert upload_mock.await_args is not None
    assert upload_mock.await_args.args[1] == f"s3://bucket/path/{product_name}.SEN3/"
    delete_mock.assert_called_once()


@pytest.mark.asyncio
async def test_process_asset_returns_nested_extracted_file_href(
    monkeypatch,
    mock_workflow_utils_logger,
):
    """Test normalized hrefs preserve nested paths below the upload root."""
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()

    def fake_extract_zip(_zip_path, extract_to):
        nested_dir = Path(extract_to) / "nested"
        nested_dir.mkdir(parents=True, exist_ok=True)
        (nested_dir / "payload.bin").write_text("payload-content")

    extract_zip_mock = MagicMock(side_effect=fake_extract_zip)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(workflow_utils, "get_upload_prefix", MagicMock(return_value="s3://bucket/path/"))

    result = await workflow_utils.process_asset("s3://bucket/path/data.zip", "data.zip")

    assert result == "s3://bucket/path/nested/payload.bin"
    delete_mock.assert_called_once()
    upload_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_process_asset_returns_zarr_metadata_href(
    monkeypatch,
    mock_workflow_utils_logger,
):
    """Test that Zarr normalization publishes root metadata and preserves the store path for readers."""
    product_name = "S00__ADF_GETAS_20000101T000000_21000101T000000_20260612T074319.zarr"
    base_uri = "s3://example-bucket/generic-prefix/TEST_FLOW_AUXIP/"
    download_mock = AsyncMock()
    upload_mock = AsyncMock()
    delete_mock = MagicMock()

    def fake_extract_zip(_zip_path, extract_to):
        zarr_array = Path(extract_to) / "getasse_height"
        zarr_array.mkdir(parents=True, exist_ok=True)
        (zarr_array / "3.17").write_text("chunk")
        (Path(extract_to) / ".zmetadata").write_text("{}")

    extract_zip_mock = MagicMock(side_effect=fake_extract_zip)

    monkeypatch.setattr(workflow_utils, "s3_download_file", download_mock)
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", upload_mock)
    monkeypatch.setattr(
        workflow_utils,
        "get_upload_prefix",
        MagicMock(
            return_value=f"{base_uri}{product_name}/",
        ),
    )

    result = await workflow_utils.process_asset(
        f"{base_uri}{product_name}.zip",
        f"{product_name}.zip",
    )

    assert result == f"{base_uri}{product_name}/.zmetadata"
    assert workflow_utils.zarr_store_root(result) == f"{base_uri}{product_name}"
    upload_mock.assert_awaited_once()
    delete_mock.assert_called_once()


@pytest.mark.asyncio
async def test_process_asset_rejects_unsupported_extension(mock_workflow_utils_logger):
    """Test unsupported archive extensions are rejected."""
    with pytest.raises(ValueError, match="Unsupported archive type"):
        await workflow_utils.process_asset("s3://bucket/path/data.raw", "data.raw")


@pytest.mark.asyncio
async def test_process_asset_keeps_source_archive_when_upload_fails(monkeypatch, mock_workflow_utils_logger):
    """The source archive remains available when publishing extracted files fails."""
    delete_mock = MagicMock()

    def fake_extract_zip(_zip_path, extract_to):
        (Path(extract_to) / "chunk").write_text("content")

    monkeypatch.setattr(workflow_utils, "s3_download_file", AsyncMock())
    monkeypatch.setattr(workflow_utils, "s3_delete", delete_mock)
    monkeypatch.setattr(workflow_utils, "extract_zip", fake_extract_zip)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", AsyncMock(side_effect=RuntimeError("upload failed")))
    monkeypatch.setattr(workflow_utils, "get_upload_prefix", MagicMock(return_value="s3://bucket/path/"))

    with pytest.raises(RuntimeError, match="upload failed"):
        await workflow_utils.process_asset("s3://bucket/path/data.zip", "data.zip")

    delete_mock.assert_not_called()


@pytest.mark.asyncio
async def test_asset_unzip_decompress_updates_supported_assets(monkeypatch, mock_workflow_utils_logger):
    """Test asset hrefs and names are updated for supported archive suffixes."""
    item = Item(id="item-1", geometry=None, bbox=None, datetime=datetime.now(UTC), properties={})
    item.add_asset("data.zip", Asset(href="s3://bucket/path/data.zip"))
    item.add_asset("bundle.tar.gz", Asset(href="s3://bucket/path/bundle.tar.gz"))
    item.add_asset("raw.bin", Asset(href="s3://bucket/path/raw.bin"))

    process_asset_mock = AsyncMock(side_effect=["s3://bucket/path/data/", "s3://bucket/path/bundle/"])
    monkeypatch.setattr(workflow_utils, "process_asset", process_asset_mock)

    updated = await workflow_utils.asset_unzip_decompress.fn(item)

    assert sorted(updated.assets.keys()) == ["bundle", "data", "raw.bin"]
    assert updated.assets["data"].href == "s3://bucket/path/data/"
    assert updated.assets["bundle"].href == "s3://bucket/path/bundle/"
    assert updated.assets["raw.bin"].href == "s3://bucket/path/raw.bin"


@pytest.mark.parametrize(
    "href, archived",
    [
        ("s3://bucket/path/data.zip", True),
        ("s3://bucket/path/DATA.ZIP", True),
        ("s3://bucket/path/data.tar", True),
        ("s3://bucket/path/DATA.TAR", True),
        ("s3://bucket/path/data.tgz", True),
        ("s3://bucket/path/S2C_OPER_GIP_TILPAR_MPC__20240729T000001_V20240904T000000_21000101T000000_B00.TGZ", True),
        ("s3://bucket/path/data.tar.gz", True),
        ("s3://bucket/path/DATA.Tar.Gz", True),
        ("s3://bucket/path/data.kml", False),
        ("s3://bucket/path/data.gz", False),
    ],
)
def test_get_archived_item_indexes_is_case_insensitive(href, archived):
    """Test archived assets are detected whatever the case of their suffix."""
    plain_item = Item(id="plain", geometry=None, bbox=None, datetime=datetime.now(UTC), properties={})
    plain_item.add_asset("plain.bin", Asset(href="s3://bucket/path/plain.bin"))
    item = Item(id="item", geometry=None, bbox=None, datetime=datetime.now(UTC), properties={})
    item.add_asset(Path(href).name, Asset(href=href))

    indexes = workflow_utils.get_archived_item_indexes(ItemCollection([plain_item, item]))

    assert indexes == ([1] if archived else [])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "asset_name, is_zip",
    [("DATA.ZIP", True), ("Data.Zip", True), ("FILE.TGZ", False), ("FILE.TAR", False), ("FILE.TAR.GZ", False)],
)
async def test_process_asset_uppercase_suffix(monkeypatch, mock_workflow_utils_logger, asset_name, is_zip):
    """Test uppercase archive suffixes are accepted and routed to the right extractor."""

    def fake_extract(_archive_path, extract_to):
        (Path(extract_to) / "file").write_text("content")

    extract_zip_mock = MagicMock(side_effect=fake_extract)
    extract_tar_mock = MagicMock(side_effect=fake_extract)

    monkeypatch.setattr(workflow_utils, "s3_download_file", AsyncMock())
    monkeypatch.setattr(workflow_utils, "s3_delete", MagicMock())
    monkeypatch.setattr(workflow_utils, "extract_zip", extract_zip_mock)
    monkeypatch.setattr(workflow_utils, "extract_tar", extract_tar_mock)
    monkeypatch.setattr(workflow_utils, "recursive_extract", MagicMock(return_value=0))
    monkeypatch.setattr(workflow_utils, "normalize_extract_dir", MagicMock(side_effect=lambda path: path))
    monkeypatch.setattr(workflow_utils, "s3_upload_dir", AsyncMock())
    monkeypatch.setattr(workflow_utils, "get_upload_prefix", MagicMock(return_value="s3://bucket/path/"))

    result = await workflow_utils.process_asset(f"s3://bucket/path/{asset_name}", asset_name)

    assert result == "s3://bucket/path/file"
    assert extract_zip_mock.call_count == int(is_zip)
    assert extract_tar_mock.call_count == int(not is_zip)


@pytest.mark.asyncio
async def test_asset_unzip_decompress_updates_uppercase_assets(monkeypatch, mock_workflow_utils_logger):
    """Test asset hrefs and names are updated for uppercase archive suffixes."""
    item = Item(id="item-1", geometry=None, bbox=None, datetime=datetime.now(UTC), properties={})
    item.add_asset("TILES.TGZ", Asset(href="s3://bucket/path/TILES.TGZ"))
    item.add_asset("DATA.ZIP", Asset(href="s3://bucket/path/DATA.ZIP"))
    item.add_asset("RAW.BIN", Asset(href="s3://bucket/path/RAW.BIN"))

    process_asset_mock = AsyncMock(side_effect=["s3://bucket/path/TILES/tiles.kml", "s3://bucket/path/DATA/"])
    monkeypatch.setattr(workflow_utils, "process_asset", process_asset_mock)

    updated = await workflow_utils.asset_unzip_decompress.fn(item)

    assert sorted(updated.assets.keys()) == ["DATA", "RAW.BIN", "TILES"]
    assert updated.assets["TILES"].href == "s3://bucket/path/TILES/tiles.kml"
    assert updated.assets["DATA"].href == "s3://bucket/path/DATA/"
    assert updated.assets["RAW.BIN"].href == "s3://bucket/path/RAW.BIN"
