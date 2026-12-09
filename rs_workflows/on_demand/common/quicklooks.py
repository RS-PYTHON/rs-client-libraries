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

"""Code shared by the quicklook flows of the processing chains."""

import base64
import io
import os
import re
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
from PIL import Image
from prefect.artifacts import acreate_markdown_artifact
from sentineltoolbox.api import S3BucketCredentials, open_datatree

from rs_common import prefect_utils
from rs_workflows.flow_utils import FlowEnv, FlowEnvArgs
from rs_workflows.utils.prefect import get_logger

PNG_MEDIA_TYPE = "image/png"
COG_MEDIA_TYPE = "image/tiff; application=geotiff; profile=cloud-optimized"
QUICKLOOK_PNG_FILENAME = "quicklook.png"
QUICKLOOK_COG_FILENAME = "quicklook.tif"
ZARR_MEDIA_TYPE = "application/vnd+zarr"
PROJECTION_EXTENSION = "https://stac-extensions.github.io/projection/v2.0.0/schema.json"
# Use one browser-friendly CRS for every georeferenced quicklook.
QUICKLOOK_CRS = "EPSG:4326"
# Longest side, in pixels, of the PNG quicklook embedded in the Prefect artifact of the run, kept small because the
# artifact is stored in the Prefect database.
ARTIFACT_PREVIEW_SIZE = 512

# Function writing the PNG and COG quicklooks of a product (data tree read from its Zarr asset, STAC item) in a
# directory, and returning their paths.
QuicklookWriter = Callable[[Any, Any, Path], tuple[Path, Path]]


def normalize_channel(values):
    """Scale and clip a channel to [0, 1] using its 2nd and 98th percentiles."""
    vmin, vmax = np.nanpercentile(values, [2, 98])
    # Resulting NaNs are converted to zero intensity when the caller builds the uint8 image.
    return np.clip((values - vmin) / (vmax - vmin), 0, 1)


def alpha_channel(shape: tuple[int, ...], visible=None) -> np.ndarray:
    """Return the uint8 alpha channel of a quicklook: opaque (255) where there is data, transparent (0) elsewhere."""
    if visible is None:
        return np.full(shape[:2], 255, dtype="uint8")
    return np.where(visible, 255, 0).astype("uint8")


def save_png(path: Path, rgb: np.ndarray, visible=None) -> None:
    """Save the RGB pixels of a quicklook as a PNG, with transparent pixels where there is no data."""
    rgba = np.dstack([rgb, alpha_channel(rgb.shape, visible)])
    Image.fromarray(rgba, "RGBA").save(path, optimize=True)


def png_data_uri(png_path: Path) -> str:
    """Return a reduced copy of a PNG quicklook as a data URI, displayable by the Prefect UI without S3 access."""
    with Image.open(png_path) as image:
        image.thumbnail((ARTIFACT_PREVIEW_SIZE, ARTIFACT_PREVIEW_SIZE))
        buffer = io.BytesIO()
        image.save(buffer, format="PNG", optimize=True)
    return f"data:{PNG_MEDIA_TYPE};base64,{base64.b64encode(buffer.getvalue()).decode('ascii')}"


def artifact_key(item_id: str) -> str:
    """Return the Prefect artifact key of the quicklook of an item: only lowercase letters, numbers and dashes."""
    return "quicklook-" + re.sub(r"[^a-z0-9]+", "-", item_id.lower()).strip("-")


async def create_quicklook_artifact(item_id: str, collection_id: str, preview: str, hrefs: dict[str, str]) -> None:
    """Add the quicklook of a catalog item to the artifacts of the Prefect run."""
    files = "\n".join(f"- `{name}`: `{href}`" for name, href in hrefs.items())
    await acreate_markdown_artifact(
        key=artifact_key(item_id),
        markdown=f"# Quicklook of `{item_id}`\n\nCollection: `{collection_id}`\n\n![{item_id}]({preview})\n\n{files}\n",
        description=f"Quicklook of {item_id}",
    )


def get_zarr_href(item) -> str:
    """
    Return the S3 href of the item's Zarr asset: the Zarr product with its metadata, rather than the assets of its
    sub-products (e.g. the MGRS tiles of a S1 ARD NRB product), whatever their order in the item.
    """
    # Accept either the declared Zarr media type or a conventional .zarr suffix.
    zarr_assets = [
        asset
        for asset in item.assets.values()
        if asset.media_type == ZARR_MEDIA_TYPE or asset.href.rstrip("/").lower().endswith(".zarr")
    ]
    zarr_assets.sort(key=lambda asset: "metadata" not in (asset.roles or []))
    for asset in zarr_assets:
        href = asset.href.rstrip("/")
        if not href.lower().startswith("s3://"):
            raise ValueError(f"The Zarr asset must use an S3 href, found: {href!r}")
        return href
    raise ValueError(f"Catalog item {item.id!r} has no Zarr asset")


async def generate_quicklooks(
    owner_id: str,
    published_items: list[dict[str, Any]],
    span_module: str,
    span_name: str,
    write_quicklooks: QuicklookWriter,
) -> dict[str, dict[str, str]]:
    """Generate, upload and register quicklooks for the published catalog items, and add them to the run artifacts."""
    if not published_items:
        raise ValueError("At least one published catalog item is required")

    logger = get_logger()
    flow_env = FlowEnv(FlowEnvArgs(owner_id=owner_id))
    with flow_env.start_span(span_module, span_name):
        catalog_client = flow_env.rs_client.get_catalog_client()
        s3_credentials = S3BucketCredentials(
            key=os.environ["S3_ACCESSKEY"],
            secret=os.environ["S3_SECRETKEY"],
            endpoint_url=os.environ["S3_ENDPOINT"],
            region_name=os.environ["S3_REGION"],
        )
        results: dict[str, dict[str, str]] = {}

        # Process items sequentially to keep a single product in memory at a time.
        for published_item in published_items:
            # The upstream processing flow returns each published item's ID and target collection.
            item_id = published_item.get("id")
            collection_id = published_item.get("collection")
            if not isinstance(item_id, str) or not isinstance(collection_id, str):
                raise ValueError("Each published item must contain string 'id' and 'collection' fields")

            # Read the catalog item first because it contains the source Zarr location.
            item = catalog_client.get_item(collection_id, item_id, owner_id=owner_id)
            if item is None:
                raise ValueError(f"Catalog item {item_id!r} was not found in collection {collection_id!r}")

            product_href = get_zarr_href(item)
            logger.info("Generating quicklooks for %s", product_href)
            # Open the generated product directly from its Zarr asset in object storage.
            product = open_datatree(product_href, credentials=s3_credentials)

            # Local files are temporary and are removed after their upload completes.
            with tempfile.TemporaryDirectory() as temporary_dir:
                png_path, cog_path = write_quicklooks(product, item, Path(temporary_dir))
                preview = png_data_uri(png_path)
                # Store quicklooks under the source product prefix in object storage.
                png_href = f"{product_href}/{QUICKLOOK_PNG_FILENAME}"
                cog_href = f"{product_href}/{QUICKLOOK_COG_FILENAME}"
                await prefect_utils.s3_upload_file(png_path, png_href)
                await prefect_utils.s3_upload_file(cog_path, cog_href)

            # Release the current product before opening the next one.
            del product

            # Describe both uploaded files as STAC thumbnail assets.
            assets = {
                QUICKLOOK_PNG_FILENAME: {
                    "href": png_href,
                    "roles": ["thumbnail"],
                    "type": PNG_MEDIA_TYPE,
                },
                QUICKLOOK_COG_FILENAME: {
                    "href": cog_href,
                    "roles": ["thumbnail"],
                    "type": COG_MEDIA_TYPE,
                    "proj:code": QUICKLOOK_CRS,
                },
            }
            # Keep existing extensions and declare the projection metadata added above.
            stac_extensions = list(item.stac_extensions)
            if PROJECTION_EXTENSION not in stac_extensions:
                stac_extensions.append(PROJECTION_EXTENSION)
            catalog_client.patch_item(
                collection_id,
                item_id,
                {"assets": assets, "stac_extensions": stac_extensions},
                owner_id=owner_id,
            )
            logger.info("Quicklooks added to catalog item %s", item_id)
            results[item_id] = {
                QUICKLOOK_PNG_FILENAME: png_href,
                QUICKLOOK_COG_FILENAME: cog_href,
            }
            # Also show the quicklook in the Prefect UI, in the artifacts of the run.
            await create_quicklook_artifact(item_id, collection_id, preview, results[item_id])

        return results
