"""Steps that run once, from the AM period's network.

These return tables only; writing them is in outputs.py.
"""

import pandas as pd

from network_builder.core.transit_headways import TransitHeadways
from network_builder.core.zone_inputs import BuildZoneInputs


def build_zone_tables(model_nodes, network_data, config, logger):
    """Build the zone, park-and-ride and fare-zone tables from the AM nodes.

    Wraps BuildZoneInputs. Returns (taz_index, p_r_nodes, fare_zones):
      taz_index  - zone nodes (is_zone == 1). Adds "Zone_id" (from i),
                   "zone_ordinal" (1..n), "Dest_eligible", "External"
                   (from Processing), "XCoord", "YCoord"; P&R attributes
                   updated from project point events.
      p_r_nodes  - park-and-ride nodes: "NodeID", "ZoneID", "XCoord",
                   "YCoord", "Capacity" (from P_RStalls), "Cost".
      fare_zones - Emme group transaction rows: "add_column" ("a"),
                   "fare_zones" (e.g. "gt2:", from the nearest TAZ),
                   "Zone_id".
    Numbers are not yet formatted for writing; see write_zone_files.
    """
    zonal_inputs = BuildZoneInputs(
        model_nodes,
        network_data.gdf_ProjectRoutes,
        network_data.df_evtPointProjectOutcomes,
        network_data.gdf_zones,
        config,
        logger,
    )
    taz_index, p_r_nodes, fare_zones = zonal_inputs.build_zone_inputs()
    return taz_index, p_r_nodes, fare_zones


def build_headways(network_data, config, logger):
    """Build the transit headways table.

    Wraps TransitHeadways. Returns one row per transit line: "LineID",
    "id" and one "hdw_<from>to<to>" column per transit_headway_mapper key
    (minutes between trips in that hour range).
    """
    headways = TransitHeadways(
        network_data.gdf_TransitLines,
        network_data.df_transit_frequencies,
        config,
        logger,
    )
    return headways.build_headways()


def _stops_for_lines(lines, transit_points, submode):
    """Stops served by ``lines``, tagged with ``submode``.

    Returns columns "submode", "x", "y", "PSRCJunctID".
    """
    stops_df = transit_points[
        transit_points["LineID"].isin(lines["LineID"].values)
    ].copy()
    stops_df["submode"] = submode
    stops_df["x"] = stops_df.geometry.x
    stops_df["y"] = stops_df.geometry.y
    return stops_df[["submode", "x", "y", "PSRCJunctID"]]


def build_transit_stops(network_data, config):
    """Build the transit stops table: one row per stop junction.

    Stops are tagged by the Mode of each line serving them, plus "z" for
    BRT (TransitType 3) and "y" for street car (TransitType 4).

    Returns "PSRCJunctID", "x", "y" and one 0/1 column per
    config.submode_dict value (bus, commuter_rail, light_rail, ferry,
    express, frequent, street_car, brt).
    """
    transit_lines = network_data.gdf_TransitLines
    transit_points = network_data.gdf_TransitPoints

    groups = [
        (transit_lines[transit_lines["Mode"] == mode], mode)
        for mode in pd.unique(transit_lines["Mode"])
    ]
    groups.append((transit_lines[transit_lines["TransitType"] == 3], "z"))  # BRT
    groups.append((transit_lines[transit_lines["TransitType"] == 4], "y"))  # street car

    df = pd.DataFrame()
    for lines, submode in groups:
        df = pd.concat([df, _stops_for_lines(lines, transit_points, submode)])

    df = df.groupby(["submode", "PSRCJunctID"]).max().reset_index()
    for submode, colname in config.submode_dict.items():
        df.loc[df["submode"] == submode, colname] = 1
    df.fillna(0, inplace=True)
    df.drop(columns=["submode"], inplace=True)
    df = df.groupby('PSRCJunctID').max().reset_index()
    return df
