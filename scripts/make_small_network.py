"""Cut the small test network (tests/fixtures/small_network) out of a file GDB.

    python scripts/make_small_network.py D:/workspace/networks/asim_2050_inputs.gdb

Writes one parquet file per input layer, named after the layer, holding
the features in a square of BOX_SIZE feet at BOX_ORIGIN (EPSG:2285):

  TransRefEdges          edges whose midpoint is in the box
  TransRefJunctions      the junctions those edges use
  taz2010                zones that intersect the box
  TurnMovements          turns between kept edges
  modeTolls              tolls of kept edges
  TransitLines           lines with at least MIN_LINE_POINTS points on kept
                         junctions in a row (in PointOrder); shapes clipped
                         to the box plus LINE_MARGIN
  TransitPoints          those points: the longest run per line
  transitFrequency       rows of kept lines
  ProjectRoutes          routes inside the box
  tblProjectsInScenarios rows of kept projects
  evtPointProjectOutcomes events at kept junctions

Columns naming people or holding edit notes are dropped. Geometry stays as
in the GDB (multi-part); the parquet data source explodes it on read, as
for a file GDB.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import geopandas as gpd
import pandas as pd
from shapely import line_merge
from shapely.geometry import LineString, MultiLineString, box

HERE = Path(__file__).resolve().parent
DEFAULT_OUT = HERE.parent / "tests" / "fixtures" / "small_network"

BOX_ORIGIN = (1290000.0, 142000.0)
BOX_SIZE = 8000.0
MIN_LINE_POINTS = 5
LINE_MARGIN = 6000.0  # feet around the box kept of transit line shapes

# Who edited what, and free-text notes: not needed, not published.
DROP = re.compile(r"(LastEditor|EditNotes|created_user|last_edited_user|BikeEditorNotes|PedBikeNotes)", re.I)


def _clean(df):
    return df[[c for c in df.columns if not DROP.search(str(c))]]


def _read(gdb, layer, is_table=False):
    df = gpd.read_file(gdb, layer=layer, ignore_geometry=is_table)
    return pd.DataFrame(df) if is_table else df


def _one_part(shape):
    """shape as one LineString: parts merged where they touch, the rest
    joined end to start in order."""
    shape = line_merge(shape) if isinstance(shape, MultiLineString) else shape
    if isinstance(shape, MultiLineString):
        shape = LineString([xy for part in shape.geoms for xy in part.coords])
    return shape


def longest_run(points, junctions):
    """The longest run of consecutive points (by PointOrder) whose junction
    is in junctions."""
    points = points.sort_values("PointOrder")
    best, run = [], []
    for idx, junction in zip(points.index, points["PSRCJunctID"]):
        if junction in junctions:
            run.append(idx)
            if len(run) > len(best):
                best = list(run)
        else:
            run = []
    return points.loc[best]


def cut(gdb):
    x0, y0 = BOX_ORIGIN
    area = box(x0, y0, x0 + BOX_SIZE, y0 + BOX_SIZE)

    edges = _read(gdb, "TransRefEdges")
    edges = edges[edges.geometry.centroid.within(area)]
    edge_ids = set(edges["PSRCEdgeID"])

    junctions = _read(gdb, "TransRefJunctions")
    junctions = junctions[junctions["PSRCjunctID"].isin(set(edges["INode"]) | set(edges["JNode"]))]
    junction_ids = set(junctions["PSRCjunctID"])

    zones = _read(gdb, "taz2010")
    zones = zones[zones.intersects(area)]

    turns = _read(gdb, "TurnMovements")
    turns = turns[turns["FrEdgeID"].isin(edge_ids) & turns["ToEdgeID"].isin(edge_ids)]

    tolls = _read(gdb, "modeTolls", is_table=True)
    tolls = tolls[tolls["PSRCEdgeID"].isin(edge_ids)]

    points = _read(gdb, "TransitPoints")
    points = points[points["PSRCJunctID"].isin(junction_ids)]
    runs = [longest_run(p, junction_ids) for _, p in points.groupby("LineID")]
    points = pd.concat([r for r in runs if len(r) >= MIN_LINE_POINTS])
    points = gpd.GeoDataFrame(points, geometry="geometry", crs=junctions.crs)

    lines = _read(gdb, "TransitLines")
    lines = lines[lines["LineID"].isin(set(points["LineID"]))]
    # Tracing uses the network links within 100 ft of a line's shape, so
    # the shapes stay, clipped to the box plus LINE_MARGIN (the full shapes
    # made this file 1.2 MB). One part per line: the reader explodes
    # multi-part shapes into rows, so the clipped pieces are joined.
    lines["geometry"] = lines.geometry.intersection(area.buffer(LINE_MARGIN)).map(_one_part)
    points = points[points["LineID"].isin(set(lines["LineID"]))]

    frequencies = _read(gdb, "transitFrequency", is_table=True)
    frequencies = frequencies[frequencies["LineID"].isin(set(lines["LineID"]))]

    routes = _read(gdb, "ProjectRoutes")
    routes = routes[routes.within(area)]

    in_scenarios = _read(gdb, "tblProjectsInScenarios", is_table=True)
    in_scenarios = in_scenarios[in_scenarios["intProjID"].isin(set(routes["intProjID"]))]

    events = _read(gdb, "evtPointProjectOutcomes", is_table=True)
    events = events[events["PSRCJunctID"].isin(junction_ids)]

    return {
        "TransRefEdges": edges,
        "TransRefJunctions": junctions,
        "taz2010": zones,
        "TurnMovements": turns,
        "modeTolls": tolls,
        "TransitLines": lines,
        "TransitPoints": points,
        "transitFrequency": frequencies,
        "ProjectRoutes": routes,
        "tblProjectsInScenarios": in_scenarios,
        "evtPointProjectOutcomes": events,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("gdb", help="file GDB with the input layers (e.g. asim_2050_inputs.gdb)")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = ap.parse_args(argv)

    args.out.mkdir(parents=True, exist_ok=True)
    for layer, df in cut(args.gdb).items():
        df = _clean(df).reset_index(drop=True)
        df.to_parquet(args.out / f"{layer}.parquet", index=False)
        print(f"{layer:<24} {len(df):>6} rows")


if __name__ == "__main__":
    main()
