"""Output steps: writing tables to disk and loading/exporting Emme networks."""

import os
import re
from pathlib import Path

import geopandas as gpd


# --------------------------------------------------------------------------- #
# Build files from the AM period
# --------------------------------------------------------------------------- #
def insert_line_at_top(file_path, line_to_insert):
    """
    Inserts a line at the top of a file without adding quotes to each line.
    """
    file_path = Path(file_path)
    # Read the existing content of the file
    with file_path.open("r") as file:
        lines = file.readlines()

    line_list = [f'{line_to_insert}\n']
    for line in lines:
        line_list.append(re.sub(r'"', '', line))
    with file_path.open("w") as file:
        file.writelines(line_list)


def write_zone_files(taz_index, p_r_nodes, fare_zones, file_system):
    """Write TAZIndex.txt, p_r_nodes.csv and transit_fare_zones.grt.

    Integer columns are written as strings (TAZIndex: NaN -> 0, then
    int32; p_r_nodes: NodeID, ZoneID, Capacity, Cost as int).
    """
    path = file_system.build_file_dir/"TAZIndex.txt"
    _df = taz_index.copy()
    _df.fillna(0, inplace=True)
    tazindex_cols = ["Zone_id", "zone_ordinal", "Dest_eligible", "External"]
    _df[tazindex_cols] = _df[tazindex_cols].astype("int32").astype("str")
    _df.to_csv(path, columns=tazindex_cols, index=False, sep="\t")

    path = file_system.build_file_dir/"p_r_nodes.csv"
    _df = p_r_nodes.copy()
    _df[["NodeID", "ZoneID", "Capacity", "Cost"]] = (
        _df[["NodeID", "ZoneID", "Capacity", "Cost"]]
        .astype("int")
        .astype("str")
    )
    _df.to_csv(
        path,
        columns=[
            "NodeID",
            "ZoneID",
            "XCoord",
            "YCoord",
            "Capacity",
            "Cost",
        ],
        index=False,
    )
    path = file_system.build_file_dir/"transit_fare_zones.grt"
    fare_zones.to_csv(path, sep = ' ', header=False, index = False)
    insert_line_at_top(path, "t groups")


def write_headways(headways, file_system):
    """Write headways.csv (with the pandas index as the first column)."""
    path =  file_system.build_file_dir/ "headways.csv"
    headways.to_csv(path)


def write_transit_stops(transit_stops, file_system):
    """Write transit_stops.csv."""
    transit_stops.to_csv(file_system.build_file_dir/"transit_stops.csv", index=False
    )


# --------------------------------------------------------------------------- #
# Per-period files
# --------------------------------------------------------------------------- #
def write_transit_segments_csv(transit_segments, time_period, file_system):
    """Write shapefiles/<P>/<P>_transit_segments.csv (with the pandas index)."""
    transit_segments.to_csv(
        os.path.join(file_system.shapefile_dir/time_period, time_period + "_transit_segments.csv")
    )


def write_period_shapefiles(model_links, model_nodes, time_period, file_system):
    """Write shapefiles/<P>/<P>_junctions.shp and <P>_edges.shp.

    Sets geopandas' io_engine to "fiona" (pyogrio caused an error here).
    The edges are written with a fresh 0..n-1 index; the caller's
    model_links is not changed.
    """
    # using pyogrio driver was causing an error here.
    # but need to use it earlier to import from file gdb.
    gpd.options.io_engine = "fiona"

    model_nodes.to_file(file_system.shapefile_dir/time_period/f"{time_period}_junctions.shp",
        driver="ESRI Shapefile",
    )

    model_links = model_links.reset_index(drop=True)
    model_links.to_file(file_system.shapefile_dir/time_period/f"{time_period}_edges.shp",
        driver="ESRI Shapefile",
    )
