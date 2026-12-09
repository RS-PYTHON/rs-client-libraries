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

"""Exercise the Sentinel-1 ARD quicklook flow, with external services and rasterio mocked."""

# pylint: disable=redefined-outer-name

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import numpy as np
import pytest
import xarray as xr
from PIL import Image
from pystac import Asset, Item

from tests.common import import_with_runner_only_mocks, quicklook_artifact_image

# Allow collection without runner-only packages.
shared, s1q = import_with_runner_only_mocks(
    "rs_workflows.on_demand.common.quicklooks",
    "rs_workflows.on_demand.sentinel1.s1_ard_quicklook",
)

OWNER = "test-owner"
COLLECTION = "s01siwcsl"
PRODUCT_HREF = "s3://test-bucket/product.zarr"
# Product bbox: 2 x 1 degrees, so the quicklook grid is 2048 x 1024 pixels
BBOX = [1.0, 43.0, 3.0, 44.0]
WIDTH, HEIGHT = 2048, 1024


def _csl_burst(west: float, scale: float, polarizations=("VV", "VH"), dates=None) -> xr.DataTree:
    """Return a CSL burst in radar geometry (range x azimuth), with its footprint corners in the SICD order."""
    shape = (8, 4, len(polarizations)) if dates is None else (len(dates), 8, 4, len(polarizations))
    dims: tuple[str, ...] = ("slant_range_time", "azimuth_time", "polarization")
    coords: dict = {"polarization": list(polarizations)}
    if dates is not None:
        dims = ("acquisition_date", *dims)
        coords["acquisition_date"] = dates
    values = np.full(shape, scale, dtype="complex64")
    # The cross-polarization is 10 times weaker than the co-polarization
    values[..., 1:] /= np.sqrt(10)
    if dates is not None:
        # Only the last acquisition has data
        values[:-1] = 0
    burst = xr.DataTree.from_dict({"measurements": xr.Dataset({"cslc": (dims, values)}, coords=coords)})
    corners = [[west, 43.0], [west, 44.0], [west + 1, 44.0], [west + 1, 43.0], [west, 43.0]]
    burst.attrs = {
        "stac_discovery": {
            "bbox": [west, 43.0, west + 1, 44.0],
            "geometry": {"type": "Polygon", "coordinates": [corners]},
        },
    }
    return burst


def _csl_product(**kwargs) -> xr.DataTree:
    """Return a CSL product with two bursts side by side."""
    product = xr.DataTree()
    product["burst_1"] = _csl_burst(1.0, 1.0, **kwargs)
    product["burst_2"] = _csl_burst(2.0, 10.0, **kwargs)
    return product


def _nrb_product(epsg="32631+3855") -> xr.DataTree:
    """Return a NRB product with one MGRS tile, in a UTM projection."""
    x = 300010.0 + 20 * np.arange(6)
    y = 4900010.0 - 20 * np.arange(4)
    gamma0 = np.ones((2, y.size, x.size), dtype="float32")
    gamma0[1] = 0.1
    tile = xr.DataTree.from_dict(
        {
            "measurements": xr.Dataset(
                {"gamma0": (("polarization", "y", "x"), gamma0)},
                coords={"polarization": ["VV", "VH"], "x": x, "y": y},
            ),
        },
    )
    properties = {"proj:epsg": epsg} if epsg else {}
    tile.attrs = {"stac_discovery": {"bbox": BBOX, "properties": properties}}
    product = xr.DataTree()
    product["T31TCJ"] = tile
    return product


def _fill_destination(**kwargs):
    """Mocked reproject: fill the left or right half of the grid with the mean of the source (left half for a source
    georeferenced from GCPs at the west of the product)."""
    destination = kwargs["destination"]
    gcps = kwargs.get("gcps")
    west = gcps is None or gcps[0].x < 2
    columns = slice(0, WIDTH // 2) if west else slice(WIDTH // 2, WIDTH)
    destination[:, columns] = np.nanmean(kwargs["source"])


@pytest.fixture
def ctx(mocker, monkeypatch):
    """Keep the image calculations real while replacing runner dependencies and remote I/O."""
    item = Item("product", None, BBOX, datetime(2026, 4, 20, tzinfo=timezone.utc), {"product:type": "S01SIWCSL"})
    item.add_asset("product", Asset(PRODUCT_HREF, media_type=shared.ZARR_MEDIA_TYPE))

    flow_env = mocker.patch.object(shared, "FlowEnv").return_value
    catalog = flow_env.rs_client.get_catalog_client.return_value
    catalog.get_item.return_value = item
    mocker.patch.object(shared, "get_logger")
    mocker.patch.object(s1q, "get_logger")
    for name, value in {
        "S3_ACCESSKEY": "testing",
        "S3_SECRETKEY": "testing",
        "S3_ENDPOINT": "https://s3.test",
        "S3_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)

    toolbox = MagicMock()
    toolbox.api.open_datatree.return_value = _csl_product()
    mocker.patch.object(shared, "S3BucketCredentials", toolbox.api.S3BucketCredentials)
    mocker.patch.object(shared, "open_datatree", toolbox.api.open_datatree)
    rasterio = MagicMock()
    # Keep the arguments of the control points to check them
    rasterio.control.GroundControlPoint.side_effect = SimpleNamespace
    rasterio.warp.reproject.side_effect = _fill_destination
    for name, replacement in {
        "rasterio": rasterio,
        "GroundControlPoint": rasterio.control.GroundControlPoint,
        "Affine": rasterio.transform.Affine,
        "from_origin": rasterio.transform.from_origin,
        "Resampling": rasterio.warp.Resampling,
        "reproject": rasterio.warp.reproject,
    }.items():
        mocker.patch.object(s1q, name, replacement)
    upload = mocker.patch.object(shared.prefect_utils, "s3_upload_file", new_callable=AsyncMock)
    artifact = mocker.patch.object(shared, "acreate_markdown_artifact", new_callable=AsyncMock)
    return SimpleNamespace(
        item=item,
        catalog=catalog,
        toolbox=toolbox.api,
        rasterio=rasterio,
        upload=upload,
        artifact=artifact,
    )


def _inspect_png_upload(images: dict):
    """Return a mocked upload that reads the real PNG in images, before the flow removes its temporary directory."""

    async def inspect_upload(path, href):
        assert href == f"{PRODUCT_HREF}/{path.name}"
        if path.suffix == ".png":
            with Image.open(path) as image:
                assert image.mode == "RGBA"
                images["png"] = np.asarray(image)

    return inspect_upload


async def test_generate_csl_quicklooks(ctx):
    """Mosaic the bursts of a CSL product, georeferenced from their corners, upload the quicklooks and register them."""
    images: dict[str, np.ndarray] = {}

    ctx.upload.side_effect = _inspect_png_upload(images)
    result = await s1q.generate_s1_ard_quicklooks.fn(OWNER, [{"id": "product", "collection": COLLECTION}])

    ctx.catalog.get_item.assert_called_once_with(COLLECTION, "product", owner_id=OWNER)
    ctx.toolbox.open_datatree.assert_called_once_with(
        PRODUCT_HREF,
        credentials=ctx.toolbox.S3BucketCredentials.return_value,
    )

    # One warp per burst and polarization, from the footprint corners of the burst
    reproject = ctx.rasterio.warp.reproject
    assert reproject.call_count == 4
    for warp in reproject.call_args_list:
        assert warp.kwargs["src_crs"] == warp.kwargs["dst_crs"] == "EPSG:4326"
        assert warp.kwargs["dst_transform"] is ctx.rasterio.transform.from_origin.return_value
        assert warp.kwargs["resampling"] is ctx.rasterio.warp.Resampling.average
        assert warp.kwargs["destination"].shape == (HEIGHT, WIDTH)
        # The intensity is averaged by blocks: 8 x 4 samples for a burst of 1 x 1 degree, in a 1024 pixels grid
        assert warp.kwargs["source"].shape == (8, 4)
    ctx.rasterio.transform.from_origin.assert_called_once_with(1.0, 44.0, 2 / 2048, 2 / 2048)
    ctx.rasterio.control.GroundControlPoint.assert_has_calls(
        [
            call(row=0, col=0, x=1.0, y=43.0),
            call(row=0, col=4, x=1.0, y=44.0),
            call(row=8, col=4, x=2.0, y=44.0),
            call(row=8, col=0, x=2.0, y=43.0),
        ],
    )
    # Intensities in decibels: |1|^2 -> 0 dB (VV), 10 times weaker -> -10 dB (VH)
    np.testing.assert_allclose(reproject.call_args_list[0].kwargs["source"], 0, atol=1e-5)
    np.testing.assert_allclose(reproject.call_args_list[1].kwargs["source"], -10, atol=1e-5)

    # COG of the RGB mosaic, with an alpha band
    cog = ctx.rasterio.open.return_value.__enter__.return_value
    ctx.rasterio.open.assert_called_once()
    assert ctx.rasterio.open.call_args.kwargs == {
        "driver": "COG",
        "height": HEIGHT,
        "width": WIDTH,
        "count": 4,
        "dtype": "uint8",
        "crs": "EPSG:4326",
        "transform": ctx.rasterio.transform.from_origin.return_value,
        "compress": "deflate",
    }
    color = s1q.ColorInterp
    assert cog.colorinterp == [color.red, color.green, color.blue, color.alpha]
    rgba = cog.write.call_args.args[0]
    assert rgba.shape == (4, HEIGHT, WIDTH)
    # Red (VV) and green (VH): the darker burst at the west, the brighter one at the east
    np.testing.assert_array_equal(rgba[:2, 0, 0], [0, 0])
    np.testing.assert_array_equal(rgba[:2, 0, -1], [255, 255])
    # The bursts cover the whole quicklook: it is opaque, even where the data is black
    assert (rgba[3] == 255).all()
    # Same pixels in the PNG
    np.testing.assert_array_equal(images["png"], np.moveaxis(rgba, 0, 2))

    href = {name: f"{PRODUCT_HREF}/{name}" for name in ("quicklook.png", "quicklook.tif")}
    ctx.catalog.patch_item.assert_called_once()
    patch_values = ctx.catalog.patch_item.call_args.args[2]
    assert patch_values["assets"]["quicklook.tif"]["proj:code"] == "EPSG:4326"
    assert patch_values["stac_extensions"] == [shared.PROJECTION_EXTENSION]
    assert result == {"product": href}

    # The quicklook is also shown in the artifacts of the run, reduced to 512 pixels on its longest side
    preview = quicklook_artifact_image(ctx.artifact)
    assert preview.shape == (512 * HEIGHT // WIDTH, 512, 4)
    np.testing.assert_array_equal(preview[0, [0, -1], :2], [[0, 0], [255, 255]])
    assert (preview[:, :, 3] == 255).all()


async def test_generate_nrb_quicklooks(ctx):
    """The tiles of a NRB product are warped from their map projection and x/y coordinates."""
    ctx.item.properties["product:type"] = "S01SIWNRB"
    ctx.toolbox.open_datatree.return_value = _nrb_product()
    images: dict[str, np.ndarray] = {}
    ctx.upload.side_effect = _inspect_png_upload(images)

    await s1q.generate_s1_ard_quicklooks.fn(OWNER, [{"id": "product", "collection": "s01siwnrb"}])

    reproject = ctx.rasterio.warp.reproject
    assert reproject.call_count == 2
    # The tile covers the product bbox: its 6 x 4 pixels are not averaged
    assert reproject.call_args_list[0].kwargs["source"].shape == (4, 6)
    assert reproject.call_args_list[0].kwargs["src_crs"] == "EPSG:32631"
    assert reproject.call_args_list[0].kwargs["src_transform"] is ctx.rasterio.transform.Affine.return_value
    # Transform from the center of the first pixel and the spacing of the coordinates
    ctx.rasterio.transform.Affine.assert_called_with(20.0, 0.0, 300000.0, 0.0, -20.0, 4900020.0)
    ctx.catalog.patch_item.assert_called_once()
    # The tile fills the west half of the quicklook: the east half has no data and is transparent
    rgba = ctx.rasterio.open.return_value.__enter__.return_value.write.call_args.args[0]
    half = WIDTH // 2
    assert (rgba[3, :, :half] == 255).all()
    assert (rgba[:, :, half:] == 0).all()
    np.testing.assert_array_equal(images["png"], np.moveaxis(rgba, 0, 2))


async def test_generate_quicklooks_of_the_last_acquisition(ctx):
    """With a stack of acquisitions, the quicklook shows the most recent one, in grey levels with one polarization."""
    dates = np.array(["2026-03-27", "2026-04-08"], dtype="datetime64[ns]")
    ctx.toolbox.open_datatree.return_value = _csl_product(polarizations=("HH",), dates=dates)

    await s1q.generate_s1_ard_quicklooks.fn(OWNER, [{"id": "product", "collection": COLLECTION}])

    reproject = ctx.rasterio.warp.reproject
    assert reproject.call_count == 2
    # The last acquisition has data: 0 dB for the first burst (the other acquisition is 0, i.e. no data)
    np.testing.assert_allclose(reproject.call_args_list[0].kwargs["source"], 0, atol=1e-5)
    rgb = ctx.rasterio.open.return_value.__enter__.return_value.write.call_args.args[0]
    # Grey levels: the 3 channels are equal
    np.testing.assert_array_equal(rgb[0], rgb[1])
    np.testing.assert_array_equal(rgb[0], rgb[2])


@pytest.mark.parametrize(
    "case, message",
    [
        ("not_s1_ard", "is not a Sentinel-1 ARD product"),
        ("no_bbox", "has no valid bbox"),
        ("empty_bbox", "has no valid bbox"),
        ("no_sub_product", "no sub-product with the 'measurements/cslc' variable"),
        ("no_corners", "has no footprint corners"),
        ("no_epsg", "has no 'proj:epsg'"),
        ("no_data", "contains no valid backscatter"),
    ],
)
async def test_generate_quicklooks_rejects_invalid_products(ctx, case, message):
    """Invalid products are rejected before uploading or registering quicklooks."""
    if case == "not_s1_ard":
        ctx.item.properties["product:type"] = "S03OLCEFR"
    elif case == "no_bbox":
        ctx.item.bbox = None
    elif case == "empty_bbox":
        ctx.item.bbox = [1.0, 43.0, 1.0, 44.0]
    elif case == "no_sub_product":
        ctx.toolbox.open_datatree.return_value = xr.DataTree()
    elif case == "no_corners":
        product = _csl_product()
        product["burst_1"].attrs = {}
        ctx.toolbox.open_datatree.return_value = product
    elif case == "no_epsg":
        ctx.item.properties["product:type"] = "S01SIWNRB"
        ctx.toolbox.open_datatree.return_value = _nrb_product(epsg=None)
    elif case == "no_data":
        ctx.rasterio.warp.reproject.side_effect = None

    with pytest.raises(ValueError, match=message):
        await s1q.generate_s1_ard_quicklooks.fn(OWNER, [{"id": "product", "collection": COLLECTION}])

    ctx.upload.assert_not_awaited()
    ctx.catalog.patch_item.assert_not_called()


def test_get_coarsening_factors_without_bbox():
    """Without the bbox of the sub-product, it is averaged to the size of the quicklook."""
    data = xr.DataArray(np.zeros((4096, 100)), dims=("y", "x"))
    assert s1q.get_coarsening_factors(data, "y", "x", None, 0.1) == {"y": 2, "x": 1}


def test_intensity_db_ignores_zero_padding():
    """The zero samples padding the bursts are not averaged with the data, and blocks of zeros have no data."""
    values = np.full((4, 4), 10.0, dtype="complex64")
    values[:, 0] = 0
    values[:2, :2] = 0
    data = xr.DataArray(values, dims=("slant_range_time", "azimuth_time"))
    result = s1q.intensity_db(data, {"slant_range_time": 2, "azimuth_time": 2})
    assert np.isnan(result[0, 0])
    np.testing.assert_allclose(result[[0, 1, 1], [1, 0, 1]], 20.0)


def test_artifact_key_is_a_valid_prefect_key():
    """The artifact key of a quicklook only contains lowercase letters, numbers and dashes, as Prefect requires."""
    assert (
        shared.artifact_key("S01SIWCSL_20260420T060000_0025_A123_S000_5D0E.zarr")
        == "quicklook-s01siwcsl-20260420t060000-0025-a123-s000-5d0e-zarr"
    )


def test_get_zarr_href_prefers_the_product_to_its_sub_products():
    """The quicklook is generated from the Zarr product, not from the assets of its sub-products (e.g. NRB tiles),
    whatever their order in the item, as the catalog doesn't keep it."""
    item = Item("product", None, None, datetime(2026, 4, 8, tzinfo=timezone.utc), {})
    item.add_asset("TILE_30TYN", Asset(f"{PRODUCT_HREF}/TILE_30TYN", media_type="application/vnd+zarr", roles=["data"]))
    item.add_asset("product.zarr", Asset(PRODUCT_HREF, media_type="application/vnd+zarr", roles=["data", "metadata"]))

    assert shared.get_zarr_href(item) == PRODUCT_HREF
