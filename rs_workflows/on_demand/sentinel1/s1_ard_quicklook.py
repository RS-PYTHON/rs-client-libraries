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
Generate quicklooks for catalogued Sentinel-1 ARD products: co-registered SLC (CSL), geocoded SLC (GSL) and normalised
radar backscatter (NRB).

A Sentinel-1 ARD product contains one sub-product per burst (CSL, GSL) or per MGRS tile (NRB), each with its own
`measurements` group. The quicklook is a mosaic of all the sub-products on a regular longitude/latitude grid covering
the product: the backscatter intensity of each sub-product is averaged by blocks (multilooking, which also reduces the
speckle), converted to decibels, then warped on the grid:

- the geocoded sub-products (GSL, NRB) from their map projection (`proj:epsg` of their `stac_discovery` attributes)
  and their `x`/`y` coordinates,
- the sub-products in radar geometry (CSL) from the four corners of their footprint (`geometry` of their
  `stac_discovery` attributes), given in the SICD order: first row (range sample) and first column (azimuth line),
  first row and last column, last row and last column, last row and first column.

With two polarizations, e.g. VV and VH, the RGB channels are the co-polarization, the cross-polarization and their
ratio, in decibels. With a single polarization, the quicklook is in grey levels. The pixels without data are
transparent, in the PNG and in the COG (alpha band).
"""

import math
from pathlib import Path
from typing import Any

import numpy as np
import rasterio
from prefect import flow
from rasterio.control import GroundControlPoint
from rasterio.enums import ColorInterp
from rasterio.transform import Affine, from_origin
from rasterio.warp import Resampling, reproject

from rs_workflows.on_demand.common.quicklooks import (
    QUICKLOOK_COG_FILENAME,
    QUICKLOOK_CRS,
    QUICKLOOK_PNG_FILENAME,
    alpha_channel,
    generate_quicklooks,
    normalize_channel,
    save_png,
)
from rs_workflows.utils.prefect import get_logger

# Measurement variable of each kind of Sentinel-1 ARD product, given by the end of its product type, e.g. S01SIWCSL
S1_ARD_MEASUREMENTS = {"CSL": "cslc", "GSL": "gslc", "NRB": "gamma0"}

# Kinds of products in radar geometry, georeferenced from the corners of their footprint
RADAR_GEOMETRY_KINDS = {"CSL"}

# Number of pixels of the longest side of the quicklook
QUICKLOOK_MAX_SIZE = 2048

POLARIZATION_DIMENSION = "polarization"
ACQUISITION_DATE_DIMENSION = "acquisition_date"


def get_product_kind(item) -> str:
    """Return the kind of a Sentinel-1 ARD product (CSL, GSL or NRB), from the product type of its item."""
    product_type = str(item.properties.get("product:type") or "")
    kind = product_type[-3:]
    if not product_type.startswith("S01") or kind not in S1_ARD_MEASUREMENTS:
        raise ValueError(
            f"Catalog item {item.id!r} is not a Sentinel-1 ARD product (CSL, GSL or NRB): "
            f"product:type = {product_type!r}",
        )
    return kind


def get_quicklook_grid(bbox) -> tuple[float, float, float, int, int]:
    """
    Return the west and north edges, the resolution (in degrees), the width and the height of the longitude/latitude
    grid of the quicklook covering a bbox.
    """
    if not bbox or len(bbox) != 4:
        raise ValueError(f"The product has no valid bbox: {bbox!r}")
    west, south, east, north = (float(value) for value in bbox)
    if not (east > west and north > south):
        raise ValueError(f"The product has no valid bbox: {bbox!r}")
    resolution = max(east - west, north - south) / QUICKLOOK_MAX_SIZE
    width = max(1, math.ceil((east - west) / resolution))
    height = max(1, math.ceil((north - south) / resolution))
    return west, north, resolution, width, height


def get_sub_products(product, variable: str) -> list[tuple[str, Any]]:
    """Return the name and node of each sub-product (burst or tile) with the measurement variable."""
    sub_products = [
        (name, node)
        for name, node in product.children.items()
        if "measurements" in node.children and variable in node["measurements"].data_vars
    ]
    if not sub_products:
        raise ValueError(f"The product contains no sub-product with the 'measurements/{variable}' variable")
    return sub_products


def get_stac_discovery(node) -> dict:
    """Return the stac_discovery attributes of a sub-product."""
    stac_discovery = node.attrs.get("stac_discovery")
    return stac_discovery if isinstance(stac_discovery, dict) else {}


def get_coarsening_factors(data, row_dim: str, col_dim: str, node_bbox, resolution: float) -> dict[str, int]:
    """
    Return the number of samples averaged in each dimension, so that the sub-product is close to the resolution of the
    quicklook: its longest side in the quicklook, given by its bbox, has about the same number of samples.
    """
    if node_bbox and len(node_bbox) == 4:
        target = math.ceil(max(node_bbox[2] - node_bbox[0], node_bbox[3] - node_bbox[1]) / resolution)
    else:
        target = QUICKLOOK_MAX_SIZE
    target = max(1, target)
    return {dim: max(1, data.sizes[dim] // target) for dim in (row_dim, col_dim)}


def intensity_db(data, factors: dict[str, int]) -> np.ndarray:
    """Return the intensity of a measurement in decibels, averaged by blocks; NaN where there is no data."""
    if np.issubdtype(data.dtype, np.complexfloating):
        # Intensity of the complex SLC samples
        data = data.real**2 + data.imag**2
    data = data.astype("float32")
    # Average the intensities, not the decibels, ignoring the samples without data: the bursts are padded with zeros
    # at their edges, which would darken the mosaic at the burst boundaries
    values = data.where(data > 0).coarsen(factors, boundary="trim").mean().values
    with np.errstate(divide="ignore", invalid="ignore"):
        return 10 * np.log10(np.where(values > 0, values, np.nan)).astype("float32")


def get_geocoded_georeference(node, data, factors: dict[str, int]) -> dict[str, Any]:
    """Return the reproject() arguments of the source of a geocoded sub-product, from its CRS and x/y coordinates."""
    properties = get_stac_discovery(node).get("properties", {})
    epsg = str(properties.get("proj:epsg") or "").split("+", 1)[0].strip()
    if not epsg:
        raise ValueError(f"The geocoded sub-product {node.name!r} has no 'proj:epsg' in its stac_discovery attributes")
    x = data["x"].values
    y = data["y"].values
    if x.size < 2 or y.size < 2:
        raise ValueError(f"The geocoded sub-product {node.name!r} has less than 2 x or y coordinates")
    # The coordinates are the centers of the pixels, the transform gives the corner of the first one
    x_step = float(x[1] - x[0])
    y_step = float(y[1] - y[0])
    transform = Affine(
        x_step * factors["x"],
        0.0,
        float(x[0]) - x_step / 2,
        0.0,
        y_step * factors["y"],
        float(y[0]) - y_step / 2,
    )
    return {"src_transform": transform, "src_crs": f"EPSG:{epsg}"}


def get_radar_georeference(node, shape: tuple[int, int]) -> dict[str, Any]:
    """Return the reproject() arguments of the source of a sub-product in radar geometry, from its footprint corners."""
    geometry = get_stac_discovery(node).get("geometry") or {}
    try:
        corners = [(float(lon), float(lat)) for lon, lat in geometry["coordinates"][0][:4]]
    except (KeyError, IndexError, TypeError, ValueError) as error:
        raise ValueError(f"The sub-product {node.name!r} has no footprint corners in its stac_discovery") from error
    if len(corners) != 4:
        raise ValueError(f"The sub-product {node.name!r} has no footprint corners in its stac_discovery")
    rows, cols = shape
    # SICD order of the image corners: FRFC, FRLC, LRLC, LRFC
    pixels = [(0, 0), (0, cols), (rows, cols), (rows, 0)]
    gcps = [GroundControlPoint(row=row, col=col, x=lon, y=lat) for (row, col), (lon, lat) in zip(pixels, corners)]
    return {"gcps": gcps, "src_crs": QUICKLOOK_CRS}


def build_mosaic(  # pylint: disable=too-many-locals
    product,
    kind: str,
    transform,
    resolution: float,
    shape: tuple[int, int],
) -> dict[str, np.ndarray]:
    """
    Return the mosaic of the intensities in decibels of the sub-products, for each polarization, on the quicklook grid
    given by its transform, resolution (in degrees) and shape (height, width).
    """
    logger = get_logger()
    variable = S1_ARD_MEASUREMENTS[kind]
    height, width = shape
    mosaics: dict[str, np.ndarray] = {}
    for name, node in get_sub_products(product, variable):
        data = node["measurements"][variable]
        if ACQUISITION_DATE_DIMENSION in data.dims:
            # Stack of several acquisitions: show the most recent one
            data = data.isel({ACQUISITION_DATE_DIMENSION: -1})
        if POLARIZATION_DIMENSION in data.dims:
            polarizations = [str(value) for value in data[POLARIZATION_DIMENSION].values]
        else:
            polarizations = [""]
        row_dim, col_dim = ("slant_range_time", "azimuth_time") if kind in RADAR_GEOMETRY_KINDS else ("y", "x")
        factors = get_coarsening_factors(data, row_dim, col_dim, get_stac_discovery(node).get("bbox"), resolution)

        for index, polarization in enumerate(polarizations):
            band = data.isel({POLARIZATION_DIMENSION: index}) if polarization else data
            source = intensity_db(band.transpose(row_dim, col_dim), factors)
            if kind in RADAR_GEOMETRY_KINDS:
                georeference = get_radar_georeference(node, source.shape)
            else:
                georeference = get_geocoded_georeference(node, band, factors)
            warped = np.full((height, width), np.nan, dtype="float32")
            reproject(
                source=source,
                destination=warped,
                src_nodata=np.nan,
                dst_transform=transform,
                dst_crs=QUICKLOOK_CRS,
                dst_nodata=np.nan,
                resampling=Resampling.average,
                **georeference,
            )
            # The first sub-product with data wins where they overlap
            mosaic = mosaics.setdefault(polarization, np.full((height, width), np.nan, dtype="float32"))
            fill = np.isnan(mosaic) & np.isfinite(warped)
            mosaic[fill] = warped[fill]
        logger.info("Sub-product %s added to the quicklook mosaic", name)
    return mosaics


def build_rgb(mosaics: dict[str, np.ndarray]) -> tuple[np.ndarray, np.ndarray]:
    """
    Return the uint8 RGB quicklook of the mosaics in decibels, and the mask of its pixels with data (0 elsewhere).

    With a co-polarization (e.g. VV) and a cross-polarization (e.g. VH), the channels are the co-polarization, the
    cross-polarization and their ratio. Otherwise, the first polarization is shown in grey levels.
    """
    co_polarization = next((pol for pol in mosaics if len(pol) == 2 and pol[0] == pol[1]), None)
    cross_polarization = next((pol for pol in mosaics if len(pol) == 2 and pol[0] != pol[1]), None)
    if co_polarization and cross_polarization:
        co_db, cross_db = mosaics[co_polarization], mosaics[cross_polarization]
        channels = [co_db, cross_db, co_db - cross_db]
    else:
        channels = [next(iter(mosaics.values()))] * 3
    visible = np.any([np.isfinite(channel) for channel in channels], axis=0)
    if not visible.any():
        raise ValueError("The product contains no valid backscatter in the quicklook area")
    rgb = np.stack(
        [np.nan_to_num(normalize_channel(channel) * 255, nan=0.0).astype("uint8") for channel in channels],
        axis=2,
    )
    rgb[~visible] = 0
    return rgb, visible


def write_quicklooks(product, item, output_dir: Path) -> tuple[Path, Path]:
    """Write the PNG and the georeferenced COG quicklooks of a Sentinel-1 ARD product."""
    kind = get_product_kind(item)
    west, north, resolution, width, height = get_quicklook_grid(item.bbox)
    transform = from_origin(west, north, resolution, resolution)
    rgb, visible = build_rgb(build_mosaic(product, kind, transform, resolution, (height, width)))

    png_path = output_dir / QUICKLOOK_PNG_FILENAME
    save_png(png_path, rgb, visible)

    cog_path = output_dir / QUICKLOOK_COG_FILENAME
    with rasterio.open(
        cog_path,
        "w",
        driver="COG",
        height=height,
        width=width,
        count=4,
        dtype="uint8",
        crs=QUICKLOOK_CRS,
        transform=transform,
        compress="deflate",
    ) as destination:
        # The fourth band is the alpha band: the pixels without data are transparent
        destination.colorinterp = [ColorInterp.red, ColorInterp.green, ColorInterp.blue, ColorInterp.alpha]
        destination.write(np.moveaxis(np.dstack([rgb, alpha_channel(rgb.shape, visible)]), 2, 0))
    return png_path, cog_path


@flow(name="generate-s1-ard-quicklooks")
async def generate_s1_ard_quicklooks(
    owner_id: str,
    published_items: list[dict[str, Any]],
) -> dict[str, dict[str, str]]:
    """Generate, upload and register quicklooks for Sentinel-1 ARD items (CSL, GSL and NRB products)."""
    return await generate_quicklooks(
        owner_id,
        published_items,
        __name__,
        "generate-s1-ard-quicklooks",
        write_quicklooks,
    )
