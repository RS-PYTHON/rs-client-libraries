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

"""Code shared by the Sentinel-3 OLCI quicklook flows."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
import rasterio
from rasterio.control import GroundControlPoint
from rasterio.enums import ColorInterp
from rasterio.transform import from_bounds
from rasterio.warp import Resampling, reproject

from rs_workflows.on_demand.common import quicklooks
from rs_workflows.on_demand.common.quicklooks import (
    QUICKLOOK_COG_FILENAME,
    QUICKLOOK_CRS,
    QUICKLOOK_PNG_FILENAME,
)

# Downsample the source arrays by this factor to keep quicklook generation fast and lightweight.
QUICKLOOK_DOWNSAMPLING_STEP = 4


def select_downsampled_geolocation(measurements):
    """Return the row/column selection and the downsampled longitude/latitude arrays."""
    longitude = measurements.longitude
    latitude = measurements.latitude
    row_dimension, column_dimension = longitude.dims

    # Rows corrupted by the S3-OLCI processor have zero longitude and latitude ("Null Island").
    first_longitude = longitude.isel({column_dimension: 0}).values
    first_latitude = latitude.isel({column_dimension: 0}).values
    good_rows = ~((first_longitude == 0) & (first_latitude == 0))
    if not good_rows.any():
        raise ValueError("The OLCI product contains no valid geolocation rows")

    # Select before loading values so full-resolution EFR arrays stay out of memory.
    selected_rows = np.flatnonzero(good_rows)[::QUICKLOOK_DOWNSAMPLING_STEP]
    selection = {
        row_dimension: selected_rows,
        column_dimension: slice(None, None, QUICKLOOK_DOWNSAMPLING_STEP),
    }
    lon = longitude.isel(selection).values
    lat = latitude.isel(selection).values
    return selection, lon, lat


def write_georeferenced_cog(cog_path: Path, lon, lat, rgb, visible=None) -> None:
    """
    Write the georeferenced COG, with an alpha band: the pixels without data (outside the swath, or out of ``visible``
    when given) are transparent.
    """
    # Ignore any remaining invalid coordinates when defining the COG bounds.
    valid_geo = np.isfinite(lon) & np.isfinite(lat)
    if not valid_geo.any():
        raise ValueError("The OLCI product contains no valid coordinates")

    # Georeference the swath directly in longitude/latitude for broad map-client support.
    x, y = lon, lat
    xmin, xmax = float(np.min(x[valid_geo])), float(np.max(x[valid_geo]))
    ymin, ymax = float(np.min(y[valid_geo])), float(np.max(y[valid_geo]))

    gcp_rows = np.linspace(0, lon.shape[0] - 1, min(20, lon.shape[0]), dtype=int)
    gcp_cols = np.linspace(0, lon.shape[1] - 1, min(20, lon.shape[1]), dtype=int)
    # Build sparse control points from the swath grid in geographic coordinates.
    gcps = [
        GroundControlPoint(row=int(row), col=int(col), x=float(x[row, col]), y=float(y[row, col]))
        for row in gcp_rows
        for col in gcp_cols
        if valid_geo[row, col]
    ]
    if not gcps:
        raise ValueError("Could not build ground control points for the OLCI product")

    # Keep the downsampled source dimensions on the regular geographic grid.
    dst_width = lon.shape[1]
    dst_height = lon.shape[0]
    dst_transform = from_bounds(xmin, ymin, xmax, ymax, dst_width, dst_height)
    warp_arguments = {
        "gcps": gcps,
        # GCP coordinates are already expressed in the destination CRS units.
        "src_crs": QUICKLOOK_CRS,
        "dst_transform": dst_transform,
        "dst_crs": QUICKLOOK_CRS,
    }

    # Warp into arrays first: the RGB pixels without data are zeroed before writing the COG.
    warped = np.zeros((3, dst_height, dst_width), dtype="uint8")
    reproject(source=np.moveaxis(rgb, 2, 0), destination=warped, resampling=Resampling.bilinear, **warp_arguments)
    # Warp the data availability without interpolation, so it stays strictly opaque or transparent. Outside the swath,
    # the destination keeps its initial transparent value.
    warped_alpha = np.zeros((dst_height, dst_width), dtype="uint8")
    reproject(
        source=quicklooks.alpha_channel(rgb.shape, visible),
        destination=warped_alpha,
        resampling=Resampling.nearest,
        **warp_arguments,
    )
    # Bilinear blending leaves dark non-zero pixels around the data: clear them.
    warped[:, warped_alpha == 0] = 0

    # Write the georeferenced image directly as a COG.
    with rasterio.open(
        cog_path,
        "w",
        driver="COG",
        height=dst_height,
        width=dst_width,
        count=4,
        dtype="uint8",
        crs=QUICKLOOK_CRS,
        transform=dst_transform,
        compress="deflate",
    ) as destination:
        destination.colorinterp = [ColorInterp.red, ColorInterp.green, ColorInterp.blue, ColorInterp.alpha]
        destination.write(np.concatenate([warped, warped_alpha[np.newaxis]]))


def save_quicklooks(output_dir: Path, lon, lat, rgb, visible=None) -> tuple[Path, Path]:
    """Save an unprojected PNG and a georeferenced COG from the same RGB pixels, transparent where there is no data."""
    png_path = output_dir / QUICKLOOK_PNG_FILENAME
    cog_path = output_dir / QUICKLOOK_COG_FILENAME
    quicklooks.save_png(png_path, rgb, visible)
    write_georeferenced_cog(cog_path, lon, lat, rgb, visible)
    return png_path, cog_path


async def generate_quicklooks(
    owner_id: str,
    published_items: list[dict[str, Any]],
    span_module: str,
    span_name: str,
    write_quicklooks: Callable[[Any, Path], tuple[Path, Path]],
) -> dict[str, dict[str, str]]:
    """Generate, upload and register quicklooks for the published OLCI catalog items, from their measurements."""
    return await quicklooks.generate_quicklooks(
        owner_id,
        published_items,
        span_module,
        span_name,
        lambda product, _item, output_dir: write_quicklooks(product.measurements, output_dir),
    )
