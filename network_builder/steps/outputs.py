"""Output steps: writing tables to disk and loading/exporting Emme networks."""

import json
import os
import re
from pathlib import Path
from shutil import copy2 as shcopy

import geopandas as gpd

# The Emme modules (inro) are imported inside the functions that use them,
# so the writers can be imported and run without Emme.


# --------------------------------------------------------------------------- #
# Emme bank
# --------------------------------------------------------------------------- #
def create_emme_bank(file_system, config):
    """Create an Emme bank and scenario."""
    import inro.emme.database.emmebank as _eb
    import inro.emme.desktop.app as app

    emmebank_dimensions_dict = json.load(open(file_system.configs_dir/"emme_bank_dimensions.json"))
    bank_path = Path(file_system.emme_dir/"emmebank")
    emmebank = _eb.create(bank_path, emmebank_dimensions_dict)
    emmebank.title = config.emmebank_title
    emmebank.unit_of_length = "mi"
    emmebank.coord_unit_length = 0.0001894
    scenario = emmebank.create_scenario(999)
    # project
    project = app.create_project(file_system.emme_dir, "emme_networks")
    desktop = app.start_dedicated(False, "SEC", project)
    data_explorer = desktop.data_explorer()
    database = data_explorer.add_database(bank_path)
    # open the database added so that there is an active one
    database.open()
    desktop.project.save()
    desktop.close()
    emme_toolbox_path = Path(f"{os.environ['EMMEPATH']}/toolboxes")
    shcopy(emme_toolbox_path/"standard.mtbx", file_system.emme_dir/"emme_networks")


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

    Written with the fiona engine (pyogrio caused an error here); the
    input GDB is read with geopandas' default engine (pyogrio).
    The edges are written with a fresh 0..n-1 index; the caller's
    model_links is not changed.
    """
    model_nodes.to_file(file_system.shapefile_dir/time_period/f"{time_period}_junctions.shp",
        driver="ESRI Shapefile",
        engine="fiona",
    )

    model_links = model_links.reset_index(drop=True)
    model_links.to_file(file_system.shapefile_dir/time_period/f"{time_period}_edges.shp",
        driver="ESRI Shapefile",
        engine="fiona",
    )


# --------------------------------------------------------------------------- #
# Emme network
# --------------------------------------------------------------------------- #
def load_emme_period(
    my_project,
    time_period,
    transit_lines,
    model_links,
    model_nodes,
    turns,
    transit_segments,
    config,
    logger,
    file_system,
):
    """Load the period's network into its Emme scenario.

    When the period has transit (transit_segments is not None), nodes get
    "invt" = 1, "wait" = 2, "hdwfr" = 0.5 and the transit lines are loaded
    from transit_segments. Works on copies: EmmeNetwork fills NaN in the
    links and re-indexes the segments in place.
    """
    from network_builder.core.emme_utilities import EmmeNetwork

    model_links = model_links.copy()
    model_nodes = model_nodes.copy()
    if transit_segments is not None:
        model_nodes["invt"] = 1
        model_nodes["wait"] = 2
        model_nodes["hdwfr"] = 0.5

        emme_network = EmmeNetwork(
            my_project,
            time_period,
            transit_lines,
            model_links,
            model_nodes,
            turns,
            config,
            logger,
            file_system,
            transit_segments.copy(),
        )
    else:
        emme_network = EmmeNetwork(
            my_project,
            time_period,
            transit_lines,
            model_links,
            model_nodes,
            turns,
            config,
            logger,
            file_system,
        )
    emme_network.load_network()


def export_build_files(my_project, time_period, has_transit, file_system):
    """Export the period's Emme scenario as .in transaction files.

    roadway/<p>_roadway.in, turns/<p>_turns.in, shape/<p>_shape.in,
    extra_attributes/<p>_link_attributes.in (the LINK and NODE extra
    attributes, and TRANSIT_LINE when has_transit: the schema columns
    flagged emme_extra, in field order), and transit/<p>_transit.in when
    has_transit.
    """
    my_project.change_primary_scenario(time_period)

    path = file_system.roadway_dir/f"{time_period.lower()}_roadway.in"

    my_project.export_base_network(path)

    if has_transit:
        path = file_system.transit_dir/f"{time_period.lower()}_transit.in"
        my_project.export_transit(path)

    path = file_system.turns_dir/f"{time_period.lower()}_turns.in"
    my_project.export_turns(path)

    path = file_system.extra_attributes_dir/f"{time_period.lower()}_link_attributes.in"

    my_project.export_extra_attributes(["LINK"], path)
    my_project.export_extra_attributes(["NODE"], path)
    if has_transit:
        my_project.export_extra_attributes(["TRANSIT_LINE"], path)

    path = file_system.shape_dir/f"{time_period.lower()}_shape.in"
    my_project.export_shape(path)
