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

"""Unit tests for rs_common/geometry_fix.py"""

from datetime import datetime, timezone

import pytest
from pystac import Item
from shapely.geometry import (
    GeometryCollection,
    LineString,
    MultiLineString,
    MultiPoint,
    MultiPolygon,
    Point,
    Polygon,
    mapping,
    shape,
)

from rs_common.geometry_fix import (
    fix_geojson_geometry,
    is_degenerate_ring,
    reduce_geometry_collection,
)

# S3 OLCI L0 footprint (S03OLCL0__20261109T121139_0056_A080_T9E5.zarr) whose last vertex is duplicated with a
# 2e-14 longitude difference: make_valid turns it into GeometryCollection(Polygon, LineString).
OLCI_L0_SPIKE_FOOTPRINT = [
    (-125.7084295629045, -81.4022999452343),
    (-127.73153892413468, -81.38219485516419),
    (-129.74304169127242, -81.35178245614125),
    (-131.73839775773195, -81.31117089245261),
    (-133.7132910793247, -81.2605022366093),
    (-135.6636819778007, -81.1999500686356),
    (-137.58585022967148, -81.12971662247237),
    (-139.47642788434035, -81.0500296241875),
    (-141.33242283062077, -80.96113887772788),
    (-143.15123147915898, -80.86331277101),
    (-144.93064279304537, -80.75683473611933),
    (-144.92466349235107, -80.7544116888861),
    (-143.14564772965574, -80.86086171779006),
    (-141.32726480484197, -80.95866151032922),
    (-139.47172492325765, -81.04752784538157),
    (-137.5816303710573, -81.12719254231871),
    (-135.65997146611124, -81.1974059966458),
    (-133.71011387194366, -81.25794066953736),
    (-131.73577504496623, -81.30859449764121),
    (-129.7409914483601, -81.34919405055386),
    (-127.73007551389233, -81.37959738042075),
    (-125.70756340719598, -81.39969643916012),
    (-123.67815582543275, -81.40941895899104),
    (-123.67841849043103, -81.41202539359001),
    (-123.67841849043101, -81.41202539359001),
    (-123.67841849043103, -81.41202539359001),
    (-125.7084295629045, -81.4022999452343),
]


def _item(geometry: dict) -> Item:
    return Item(
        id="test-item",
        geometry=geometry,
        bbox=list(shape(geometry).bounds),
        datetime=datetime(2026, 11, 9, tzinfo=timezone.utc),
        properties={},
    )


def test_fix_geojson_geometry_reduces_geometry_collection_created_by_make_valid():
    """A polygon that make_valid turns into a GeometryCollection is published as a valid Polygon."""
    item = _item({"type": "Polygon", "coordinates": [OLCI_L0_SPIKE_FOOTPRINT]})
    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.bbox is not None
    fixed = shape(item.geometry)
    assert item.geometry["type"] == "Polygon"
    assert fixed.is_valid
    assert fixed.exterior.is_ccw
    assert fixed.area == pytest.approx(Polygon(OLCI_L0_SPIKE_FOOTPRINT).buffer(0).area)
    assert tuple(item.bbox) == pytest.approx(fixed.bounds)


def test_fix_geojson_geometry_keeps_input_geometry_collection():
    """A valid GeometryCollection provided by the processor is kept as is."""
    collection = GeometryCollection(
        [Polygon([(0, 0), (0, 1), (1, 1), (1, 0)]).reverse(), LineString([(2, 2), (3, 3)]), Point(5, 5)],
    )
    item = _item(mapping(collection))
    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.bbox is not None
    assert shape(item.geometry).equals(collection)
    assert item.geometry["type"] == "GeometryCollection"
    assert len(item.geometry["geometries"]) == 3
    assert tuple(item.bbox) == pytest.approx(collection.bounds)


@pytest.mark.parametrize(
    "geometry, expected_type",
    [
        (GeometryCollection([Polygon([(0, 0), (1, 0), (1, 1)]), Point(5, 5)]), Polygon),
        (
            GeometryCollection([Polygon([(0, 0), (1, 0), (1, 1)]), Polygon([(3, 0), (4, 0), (4, 1)])]),
            MultiPolygon,
        ),
        (GeometryCollection([LineString([(0, 0), (1, 1)]), Point(5, 5)]), LineString),
        (GeometryCollection([LineString([(0, 0), (1, 1)]), LineString([(3, 3), (4, 4)])]), MultiLineString),
        (GeometryCollection([Point(0, 0)]), Point),
        (GeometryCollection([Point(0, 0), Point(1, 1)]), MultiPoint),
        (GeometryCollection(), GeometryCollection),
        (Polygon([(0, 0), (1, 0), (1, 1)]), Polygon),
    ],
)
def test_reduce_geometry_collection(geometry, expected_type):
    """Only the highest-dimension parts of a GeometryCollection are kept, other geometries are unchanged."""
    assert type(reduce_geometry_collection(geometry)) is expected_type  # pylint: disable=unidiomatic-typecheck


# Footprints of Sentinel-1 ARD products written by s1-ard-core, whose corners are not in the right order: an NRB product
# (two swapped eastern corners) and a CSL product (corners of the bursts merged with min/max).
NRB_BOW_TIE_FOOTPRINT = [
    (-0.572704, 42.302452),
    (-0.572704, 46.047628),
    (4.396411, 43.326257),
    (4.396411, 45.037023),
    (-0.572704, 42.302452),
]
CSL_BOW_TIE_FOOTPRINT = [
    (1.01165, 42.985907),
    (0.968384, 44.779559),
    (2.392725, 42.944461),
    (2.439978, 45.080364),
    (1.01165, 42.985907),
]


@pytest.mark.parametrize("footprint", [NRB_BOW_TIE_FOOTPRINT, CSL_BOW_TIE_FOOTPRINT])
def test_fix_geojson_geometry_reorders_bow_tie_quadrilateral(footprint):
    """A self-intersecting quadrilateral gets its vertices reordered, instead of being split into two triangles."""
    assert not Polygon(footprint).is_valid
    item = _item(mapping(Polygon(footprint)))
    bbox = item.bbox
    assert bbox is not None

    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.bbox is not None
    fixed = shape(item.geometry)
    assert isinstance(fixed, Polygon)
    assert fixed.is_valid
    assert fixed.exterior.is_ccw
    # Same four vertices, connected as their convex hull
    assert set(fixed.exterior.coords) == set(footprint)
    assert fixed.equals(MultiPoint(footprint[:-1]).convex_hull)
    assert list(item.bbox) == list(bbox)


def test_fix_geojson_geometry_does_not_reorder_other_invalid_polygons():
    """Invalid polygons that are not quadrilaterals are repaired by make_valid, as before."""
    # Bow tie with 5 vertices: split into two polygons
    footprint = [(0.0, 0.0), (0.0, 2.0), (1.0, 1.5), (2.0, 0.0), (2.0, 2.0), (0.0, 0.0)]
    assert not Polygon(footprint).is_valid
    item = _item(mapping(Polygon(footprint)))

    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert isinstance(shape(item.geometry), MultiPolygon)


# First part of the S3 SLSTR L0 footprint (S03SLSL0__20261210T125055_00299_A0138_T715.zarr): 4 positions that differ
# by 3e-14 degrees. Shapely keeps it as a valid polygon, but the catalog rejects it: "degenerate ring area is zero".
SLSTR_L0_SLIVER = [
    (120.68084270338224, 62.29242949091637),
    (120.68084270338227, 62.29242949091637),
    (120.68084270338227, 62.292429490916376),
    (120.68084270338224, 62.29242949091637),
]
# Second part of this footprint, a valid swath
SLSTR_L0_SWATH = [
    (117.96935989232267, 65.3327520665417),
    (119.3919998045059, 63.81808569029857),
    (120.68084270338227, 62.292429490916376),
    (120.68603330221347, 62.29324924373789),
    (119.39743645474758, 63.818949585448735),
    (117.97506534099912, 65.33366542633728),
    (116.39383858995618, 66.83532853647745),
    (114.6224722922891, 68.32131532902137),
    (112.6216316073849, 69.78825895723088),
    (110.34149620615545, 71.2317863193966),
    (107.7186014975627, 72.64614697013526),
    (104.67187925220037, 74.02368737202735),
    (101.09805902355384, 75.35410878495652),
    (96.86725767458009, 76.62343795485498),
    (91.82117884681614, 77.81266213868162),
    (91.8126191745902, 77.81085604659037),
    (96.8588210745701, 76.62178990284715),
    (101.08990569019542, 75.35260086371709),
    (104.66408455790949, 74.02230218034354),
    (107.71119120017894, 72.64486877837956),
    (110.33446857409174, 71.23060140033736),
    (112.61497058974993, 69.78715553310728),
    (114.61615510615087, 68.3202833676331),
    (116.38783997857817, 66.83435950756925),
    (117.96935989232267, 65.3327520665417),
]


def test_fix_geojson_geometry_removes_zero_area_polygons():
    """A MultiPolygon part that the catalog rejects because its area is zero is removed."""
    assert Polygon(SLSTR_L0_SLIVER).is_valid
    assert is_degenerate_ring(SLSTR_L0_SLIVER)
    item = _item({"type": "MultiPolygon", "coordinates": [[SLSTR_L0_SLIVER], [SLSTR_L0_SWATH]]})

    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.bbox is not None
    assert item.geometry["type"] == "Polygon"
    fixed = shape(item.geometry)
    assert fixed.is_valid
    assert fixed.exterior.is_ccw
    assert fixed.equals(Polygon(SLSTR_L0_SWATH))
    assert not is_degenerate_ring(item.geometry["coordinates"][0])
    assert tuple(item.bbox) == pytest.approx(fixed.bounds)


def test_fix_geojson_geometry_removes_zero_area_holes_and_keeps_multipolygons():
    """The zero area holes are removed, and a MultiPolygon with several valid parts stays a MultiPolygon."""
    square = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)]
    other = [(2.0, 0.0), (3.0, 0.0), (3.0, 1.0), (2.0, 1.0), (2.0, 0.0)]
    sliver_hole = [(0.5, 0.5), (0.5, 0.5 + 1e-15), (0.5 + 1e-15, 0.5), (0.5, 0.5)]
    item = _item({"type": "MultiPolygon", "coordinates": [[square, sliver_hole], [other]]})

    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.geometry["type"] == "MultiPolygon"
    assert [len(polygon) for polygon in item.geometry["coordinates"]] == [1, 1]
    assert shape(item.geometry).equals(MultiPolygon([Polygon(square), Polygon(other)]))


def test_fix_geojson_geometry_keeps_fully_degenerate_footprint():
    """With no footprint of positive area left, the geometry is kept as is: there is nothing better to publish."""
    item = _item({"type": "MultiPolygon", "coordinates": [[SLSTR_L0_SLIVER]]})

    fix_geojson_geometry(item)

    assert item.geometry is not None
    assert item.geometry["type"] == "MultiPolygon"
    assert len(item.geometry["coordinates"]) == 1
