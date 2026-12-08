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

"""Exercise quicklook generation through the flow, with external services and rasterio mocked."""

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import numpy as np
import pytest
import xarray as xr
from PIL import Image
from pystac import Asset, Item

from tests.common import import_with_runner_only_mocks, quicklook_artifact_image

# Allow collection without runner-only packages.
shared, common, l1, l2 = import_with_runner_only_mocks(
    "rs_workflows.on_demand.common.quicklooks",
    "rs_workflows.on_demand.sentinel3.olci_quicklook_common",
    "rs_workflows.on_demand.sentinel3.s3_l1_olci_quicklook",
    "rs_workflows.on_demand.sentinel3.s3_l2_olci_quicklook",
)

OWNER = "test-owner"
PRODUCT_HREF = "s3://test-bucket/product.zarr"
FILE_EXTENSION = "https://stac-extensions.github.io/file/v2.1.0/schema.json"


class OlciQuicklookTests:
    """Run the same catalog, image and failure scenarios for either OLCI processing level."""

    level = 1

    @pytest.fixture(name="quicklook_context")
    def _quicklook_context(self, mocker, monkeypatch):
        """Keep the image calculations real while replacing runner dependencies and remote I/O."""
        if self.level == 1:
            channels = ("oa08_radiance", "oa06_radiance", "oa04_radiance")
            generate = l1.generate_s3l1_olci_quicklooks.fn
        else:
            channels = ("otci", "gifapar", "iwv")
            generate = l2.generate_s3l2_olci_quicklooks.fn
        collection = f"olci-l{self.level}"
        # Build a small swath with distinct band patterns to check RGB channel mapping and scaling.
        rows, columns = np.indices((9, 8))
        values = (rows * 8 + columns).astype(float)
        measurements = xr.Dataset(
            {
                "longitude": (("rows", "columns"), 10.0 + columns),
                "latitude": (("rows", "columns"), 50.0 - rows),
                channels[0]: (("rows", "columns"), values),
                channels[1]: (("rows", "columns"), -values),
                channels[2]: (("rows", "columns"), columns.astype(float)),
            },
        )
        # This row must be removed before downsampling the remaining rows.
        measurements.longitude.values[0, :] = 0
        measurements.latitude.values[0, :] = 0

        # Put an unrelated asset first so Zarr discovery must select the product asset.
        item = Item("product", None, None, datetime(2025, 6, 12, tzinfo=timezone.utc), {})
        item.stac_extensions = [FILE_EXTENSION]
        item.add_asset("metadata", Asset("s3://test-bucket/metadata.json", media_type="application/json"))
        item.add_asset("product", Asset(PRODUCT_HREF + "/", media_type=shared.ZARR_MEDIA_TYPE))

        # Replace Prefect setup and catalog access, and supply harmless S3 credentials.
        flow_env = mocker.patch.object(shared, "FlowEnv").return_value
        catalog = flow_env.rs_client.get_catalog_client.return_value
        catalog.get_item.return_value = item
        mocker.patch.object(shared, "get_logger")
        for name, value in {
            "S3_ACCESSKEY": "testing",
            "S3_SECRETKEY": "testing",
            "S3_ENDPOINT": "https://s3.test",
            "S3_REGION": "us-east-1",
        }.items():
            monkeypatch.setenv(name, value)

        # Patch the imported symbols where they are used, with fresh mocks for each test.
        toolbox = MagicMock()
        toolbox.api.open_datatree.return_value = SimpleNamespace(measurements=measurements)
        rasterio = MagicMock()
        mocker.patch.object(shared, "S3BucketCredentials", toolbox.api.S3BucketCredentials)
        mocker.patch.object(shared, "open_datatree", toolbox.api.open_datatree)
        for name, replacement in {
            "rasterio": rasterio,
            "GroundControlPoint": rasterio.control.GroundControlPoint,
            "from_bounds": rasterio.transform.from_bounds,
            "Resampling": rasterio.warp.Resampling,
            "reproject": rasterio.warp.reproject,
        }.items():
            mocker.patch.object(common, name, replacement)
        # Capture uploads without contacting S3; expose the setup for each test to customize.
        upload = mocker.patch.object(shared.prefect_utils, "s3_upload_file", new_callable=AsyncMock)
        artifact = mocker.patch.object(shared, "acreate_markdown_artifact", new_callable=AsyncMock)
        return SimpleNamespace(
            generate=generate,
            collection=collection,
            published_items=[{"id": "product", "collection": collection}],
            red_channel=channels[0],
            item=item,
            measurements=measurements,
            catalog=catalog,
            toolbox=toolbox.api,
            rasterio=rasterio,
            upload=upload,
            artifact=artifact,
        )

    @pytest.mark.parametrize("projection_present", [False, True])
    async def test_generate_quicklooks(self, quicklook_context, projection_present):
        """Generate RGB/PNG, request a georeferenced COG, upload both and register their assets."""
        # Prepare an item with or without existing projection metadata.
        ctx = quicklook_context
        if projection_present:
            ctx.item.stac_extensions.append(shared.PROJECTION_EXTENSION)
            # Also exercise Zarr detection by suffix, without a declared media type.
            ctx.item.assets["product"].media_type = None

        # Inspect the real PNG during upload, before the flow removes its temporary directory.
        async def inspect_upload(path, href):
            assert href == f"{PRODUCT_HREF}/{path.name}"
            if path.suffix == ".png":
                with Image.open(path) as image:
                    assert image.format == "PNG"
                    assert image.mode == "RGBA"
                    assert image.size == (2, 2)
                    # Every pixel has data: the PNG is opaque
                    assert (np.asarray(image)[:, :, 3] == 255).all()

        ctx.upload.side_effect = inspect_upload
        # Execute the flow body so Zarr discovery, RGB calculation and image writing all run.
        result = await ctx.generate(OWNER, ctx.published_items)

        # Check that the catalog lookup and product read use the expected owner, href and credentials.
        ctx.catalog.get_item.assert_called_once_with(ctx.collection, "product", owner_id=OWNER)
        ctx.toolbox.S3BucketCredentials.assert_called_once_with(
            key="testing",
            secret="testing",
            endpoint_url="https://s3.test",
            region_name="us-east-1",
        )
        ctx.toolbox.open_datatree.assert_called_once_with(
            PRODUCT_HREF,
            credentials=ctx.toolbox.S3BucketCredentials.return_value,
        )
        # Check both upload destinations and cleanup of the shared temporary directory.
        png_path, cog_path = (entry.args[0] for entry in ctx.upload.await_args_list)
        assert png_path.name == "quicklook.png"
        assert cog_path.name == "quicklook.tif"
        assert png_path.parent == cog_path.parent
        assert not png_path.parent.exists()
        ctx.upload.assert_has_awaits(
            [call(png_path, f"{PRODUCT_HREF}/quicklook.png"), call(cog_path, f"{PRODUCT_HREF}/quicklook.tif")],
        )

        # Check COG settings and control points derived from the filtered, downsampled coordinates.
        ctx.rasterio.transform.from_bounds.assert_called_once_with(10.0, 45.0, 14.0, 49.0, 2, 2)
        transform = ctx.rasterio.transform.from_bounds.return_value
        ctx.rasterio.open.assert_called_once_with(
            cog_path,
            "w",
            driver="COG",
            height=2,
            width=2,
            count=4,
            dtype="uint8",
            crs="EPSG:4326",
            transform=transform,
            compress="deflate",
        )
        cog = ctx.rasterio.open.return_value.__enter__.return_value
        color = common.ColorInterp
        assert cog.colorinterp == [color.red, color.green, color.blue, color.alpha]
        assert cog.write.call_args.args[0].shape == (4, 2, 2)
        ctx.rasterio.control.GroundControlPoint.assert_has_calls(
            [
                call(row=0, col=0, x=10.0, y=49.0),
                call(row=0, col=1, x=14.0, y=49.0),
                call(row=1, col=0, x=10.0, y=45.0),
                call(row=1, col=1, x=14.0, y=45.0),
            ],
        )
        # Inspect the real RGB array and projection arguments passed to the mocked reprojection.
        assert ctx.rasterio.warp.reproject.call_count == 2
        warp_args = ctx.rasterio.warp.reproject.call_args_list[0].kwargs
        rgb = warp_args["source"]
        assert rgb.shape == (3, 2, 2)
        assert rgb.dtype == np.uint8
        np.testing.assert_array_equal(rgb[:, 0, 0], [0, 255, 0])
        np.testing.assert_array_equal(rgb[:, 1, 1], [255, 0, 255])
        assert warp_args["src_crs"] == warp_args["dst_crs"] == "EPSG:4326"
        assert warp_args["dst_transform"] is transform
        assert warp_args["resampling"] is ctx.rasterio.warp.Resampling.bilinear
        # The alpha band is warped without interpolation: every pixel of the swath has data
        alpha_args = ctx.rasterio.warp.reproject.call_args_list[1].kwargs
        np.testing.assert_array_equal(alpha_args["source"], np.full((2, 2), 255))
        assert alpha_args["resampling"] is ctx.rasterio.warp.Resampling.nearest

        # Check thumbnail metadata, preservation of the file extension and a single projection extension.
        assets = {
            "quicklook.png": {
                "href": f"{PRODUCT_HREF}/quicklook.png",
                "roles": ["thumbnail"],
                "type": "image/png",
            },
            "quicklook.tif": {
                "href": f"{PRODUCT_HREF}/quicklook.tif",
                "roles": ["thumbnail"],
                "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                "proj:code": "EPSG:4326",
            },
        }
        ctx.catalog.patch_item.assert_called_once_with(
            ctx.collection,
            "product",
            {"assets": assets, "stac_extensions": [FILE_EXTENSION, shared.PROJECTION_EXTENSION]},
            owner_id=OWNER,
        )
        assert result == {"product": {name: asset["href"] for name, asset in assets.items()}}

        # The quicklook is also shown in the artifacts of the run, with the same pixels as the uploaded PNG.
        assert ctx.artifact.await_args.kwargs["key"] == "quicklook-product"
        for asset in assets.values():
            assert asset["href"] in ctx.artifact.await_args.kwargs["markdown"]
        preview = quicklook_artifact_image(ctx.artifact)
        assert preview.shape == (2, 2, 4)
        np.testing.assert_array_equal(preview[:, :, :3], np.moveaxis(rgb, 0, 2))

    @pytest.mark.parametrize(
        "case, message",
        [
            ("empty", "At least one published catalog item"),
            ("missing_id", "string 'id' and 'collection'"),
            ("invalid_collection", "string 'id' and 'collection'"),
            ("not_found", "was not found"),
            ("no_zarr", "has no Zarr asset"),
            ("non_s3", "must use an S3 href"),
        ],
    )
    async def test_generate_quicklooks_rejects_invalid_items(self, quicklook_context, case, message):
        """Reject invalid catalog inputs before reading the product or publishing quicklooks."""
        # Introduce the selected input error into an otherwise valid catalog setup.
        ctx = quicklook_context
        published: list[dict[str, Any]] = ctx.published_items
        if case == "empty":
            published = []
        elif case == "missing_id":
            published = [{"collection": ctx.collection}]
        elif case == "invalid_collection":
            published = [{"id": "product", "collection": 123}]
        elif case == "not_found":
            ctx.catalog.get_item.return_value = None
        elif case == "no_zarr":
            ctx.item.assets.pop("product")
        elif case == "non_s3":
            ctx.item.assets["product"].href = "https://example.test/product.zarr"

        # Call the flow and check that its validation reports the expected input error.
        with pytest.raises(ValueError, match=message):
            await ctx.generate(OWNER, published)

        # Invalid items must stop processing before any product read, upload or catalog update.
        ctx.toolbox.open_datatree.assert_not_called()
        ctx.upload.assert_not_awaited()
        ctx.catalog.patch_item.assert_not_called()

    @pytest.mark.parametrize(
        "case, message",
        [
            ("zero_geolocation", "no valid geolocation rows"),
            ("nan_coordinates", "no valid coordinates"),
        ],
    )
    async def test_generate_quicklooks_rejects_invalid_measurements(self, quicklook_context, case, message):
        """Exercise helper validation through the flow with malformed source arrays."""
        # Corrupt geolocation while keeping catalog discovery valid.
        ctx = quicklook_context
        if case == "zero_geolocation":
            ctx.measurements.longitude.values[:] = 0
            ctx.measurements.latitude.values[:] = 0
        elif case == "nan_coordinates":
            ctx.measurements.longitude.values[:] = np.nan
            ctx.measurements.latitude.values[:] = np.nan

        # Reach the internal image helpers through the flow and check their validation error.
        with pytest.raises(ValueError, match=message):
            await ctx.generate(OWNER, ctx.published_items)

        # The product was read, but invalid measurements must prevent COG writing and publication.
        ctx.toolbox.open_datatree.assert_called_once()
        ctx.rasterio.open.assert_not_called()
        ctx.upload.assert_not_awaited()
        ctx.catalog.patch_item.assert_not_called()

    async def test_generate_quicklooks_accepts_constant_values(self, quicklook_context):
        """A constant channel becomes zero intensity without preventing publication."""
        ctx = quicklook_context
        ctx.measurements[ctx.red_channel].values[:] = 1
        # Equal percentiles produce NaNs during scaling, which are then converted to zero.
        with np.errstate(invalid="ignore", divide="ignore"):
            await ctx.generate(OWNER, ctx.published_items)

        rgb = ctx.rasterio.warp.reproject.call_args_list[0].kwargs["source"]
        assert np.all(rgb[0] == 0)
        assert ctx.upload.await_count == 2
        ctx.catalog.patch_item.assert_called_once()

    async def test_generate_quicklooks_does_not_patch_after_upload_failure(self, quicklook_context):
        """Do not register incomplete quicklooks if the second upload fails; clean temporary files."""
        # Let the PNG upload succeed, then simulate a failure when uploading the COG.
        ctx = quicklook_context
        ctx.upload.side_effect = [None, RuntimeError("Upload failed")]

        # Execute the flow and check that the upload failure propagates to the caller.
        with pytest.raises(RuntimeError, match="Upload failed"):
            await ctx.generate(OWNER, ctx.published_items)

        # Both uploads were attempted; the catalog stays untouched and temporary files are removed.
        assert ctx.upload.await_count == 2
        ctx.catalog.patch_item.assert_not_called()
        ctx.artifact.assert_not_awaited()
        assert not ctx.upload.await_args_list[0].args[0].parent.exists()

    def test_save_quicklooks_makes_pixels_without_data_transparent(self, quicklook_context, tmp_path):
        """The pixels without data are transparent in the PNG and in the alpha band of the COG."""
        ctx = quicklook_context
        lon, lat = np.meshgrid([10.0, 11.0], [46.0, 45.0])
        rgb = np.full((2, 2, 3), 7, dtype="uint8")
        visible = np.array([[True, False], [True, True]])

        png_path, _cog_path = common.save_quicklooks(tmp_path, lon, lat, rgb, visible)

        with Image.open(png_path) as image:
            rgba = np.asarray(image)
        np.testing.assert_array_equal(rgba[:, :, 3], [[255, 0], [255, 255]])
        np.testing.assert_array_equal(rgba[:, :, :3], rgb)
        alpha_args = ctx.rasterio.warp.reproject.call_args_list[1].kwargs
        np.testing.assert_array_equal(alpha_args["source"], [[255, 0], [255, 255]])
