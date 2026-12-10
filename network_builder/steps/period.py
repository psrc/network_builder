"""Steps that run once per time period."""

import multiprocessing as mp

import numpy as np
import pandas as pd
from rasterstats import point_query

from network_builder.core.bike_network_parallel import calc_slope_parallel, init_pool
from network_builder.core.scenario_links import BuildScenarioLinks
from network_builder.core.transit_segments import ConfigureTransitSegments
from network_builder.core.transit_segments_parallel import (
    init_transit_segment_pool,
    trace_transit_route,
)


def assemble_period_network(edges, junctions, hov_tables, time_period, crs):
    """Combine the scenario network with the HOV pieces active in time_period.

    HOV edges are those with IJLanesHOV<period> or JILanesHOV<period> > 0;
    HOV junctions and weave edges are those touching those HOV edges.

    Returns (tod_edges, tod_junctions):
      tod_edges     - edges + period weave edges + period HOV edges. Adds
                      "index" (the pre-concat row index, from reset_index).
      tod_junctions - junctions + period HOV junctions. Adds "index".
    Both have crs set to ``crs``.
    """
    # get hov edges & junctions that are in this time period
    ij_field_name = "IJLanesHOV" + time_period
    ji_field_name = "JILanesHOV" + time_period
    # Get edges that have an hov attribute for this time period
    hov_edges = hov_tables["hov_edges"][
        (hov_tables["hov_edges"][ij_field_name] > 0)
        | (hov_tables["hov_edges"][ji_field_name] > 0)
    ]
    hov_junction_list = list(
        set(hov_edges.NewINode.tolist() + hov_edges.NewJNode.tolist())
    )
    hov_junctions = hov_tables["hov_junctions"][
        hov_tables["hov_junctions"].ScenarioNodeID.isin(hov_junction_list)
    ]

    hov_weave_edges = hov_tables["hov_weave_edges"][
        (hov_tables["hov_weave_edges"].NewINode.isin(hov_junction_list))
        | (hov_tables["hov_weave_edges"].NewJNode.isin(hov_junction_list))
    ]

    tod_edges = pd.concat([edges, pd.DataFrame(hov_weave_edges)])
    tod_edges = pd.concat(
        [tod_edges, pd.DataFrame(hov_edges)],
    )
    # need to reset so we dont have duplicate index values
    tod_edges.reset_index(inplace=True)
    tod_edges.crs = crs

    tod_junctions = pd.concat([junctions, hov_junctions])
    tod_junctions.reset_index(inplace=True)
    tod_junctions.crs = crs
    return tod_edges, tod_junctions


def build_model_links(tod_edges, tod_junctions, time_period, config, logger):
    """Build the directed Emme model links and nodes for time_period.

    Wraps BuildScenarioLinks (reversible directions from
    config.reversibles[time_period]) and logs any duplicate link ids.

    Returns (model_links, model_nodes):
      model_links - one row per directed link, with the columns of the
                    config's ModelLinks schema: the Emme link attributes
                    (direction, i, j, length, modes, type, lanes, vdf,
                    ul1-ul3, toll1-toll3, trkc1-trkc3, ttf), the edge
                    columns kept, "bkfac" and "id" ("i-j"); IJ/JI
                    attributes are swapped on reverse links.
      model_nodes - the columns of the config's ModelNodes schema, with
                    "i" (= ScenarioNodeID) and "is_zone".
    """
    scenario_links = BuildScenarioLinks(
        tod_edges,
        tod_junctions,
        time_period,
        config,
        logger,
        config.reversibles[time_period][0],
        config.reversibles[time_period][1],
    )
    model_links = scenario_links.full_network
    dupes = model_links.loc[model_links["id"].duplicated(keep=False), "id"].unique()
    if len(dupes):
        logger.error("Duplicate links in %s: %s", time_period, ",".join(map(str, dupes)))

    model_nodes = scenario_links.junctions
    return model_links, model_nodes


def add_link_weight(model_links):
    """Add the shortest-path weight used when tracing transit routes.

    Adds "weight": the link's geometric length (CRS units, i.e. feet; this
    is GeoDataFrame.length, not the "length" column in miles), halved for
    managed links (is_managed == 1).
    """
    model_links = model_links.copy()
    model_links["weight"] = np.where(
        model_links["is_managed"] == 1,
        0.5 * model_links.length,
        model_links.length,
    )
    return model_links


def period_route_ids(transit_lines, time_period):
    """LineIDs of the transit lines that run in time_period (Headway_<period> > 0)."""
    return transit_lines.loc[
        transit_lines["Headway_" + time_period] > 0
    ].LineID.tolist()


def trace_transit(model_links, transit_lines, transit_points, time_period, config, logger):
    """Trace the period's transit routes onto the model links.

    Routes are the transit_lines with Headway_<period> > 0, traced in a
    multiprocessing pool over links with i and j > max_zone_number, modes
    != "wk" and lanes > 0. transit_points needs "NewNodeID". When there are
    more than one segment they are configured with ConfigureTransitSegments.

    Returns None when the period has no routes. Otherwise one row per
    segment: "route_id", "INode", "JNode", "order", plus, once configured,
    "stop_number", "is_stop", "i", "j", "length", "ttf" (transit time
    function), "stop_to_stop_distance", "loop_index", "seg_id", "ij",
    "transit_mode", "LineID". With one segment or none the unconfigured
    table is returned.
    """
    route_id_list = period_route_ids(transit_lines, time_period)
    logger.info("%s transit routes run in %s", len(route_id_list), time_period)
    if not route_id_list:
        return None

    logger.info("Start tracing %s routes", len(route_id_list))

    # when tracing, only use edges that support transit
    transit_edges = model_links.loc[
        (model_links.i > config.max_zone_number)
        & (model_links.j > config.max_zone_number)
    ].copy()
    transit_edges = transit_edges.loc[transit_edges["modes"] != "wk"]
    transit_edges = transit_edges.loc[transit_edges["lanes"] > 0]
    logger.info("number of pools is %s", config.number_of_pools)
    # The initializer sets the module globals the workers read; it runs in
    # each worker process only, never in this one.
    pool = mp.Pool(
        processes=config.number_of_pools,
        initializer=init_transit_segment_pool,
        initargs=(transit_edges, transit_lines, transit_points),
    )
    results = pool.map(
        trace_transit_route,
        route_id_list,
    )

    results = [item for sublist in results for item in sublist]

    pool.close()
    pool.join()

    transit_segments = pd.DataFrame(results)
    logger.info("transit segments %s", len(transit_segments))

    if len(transit_segments) > 1:
        configured = ConfigureTransitSegments(
            time_period,
            transit_segments,
            transit_lines,
            model_links,
            config,
            logger,
        )
        transit_segments = configured.configure()
    else:
        logger.warning(
            "Warning: There are no transit segements to build transit routes!"
        )
    return transit_segments


def compute_bike_slope(model_links, config, logger):
    """Compute the average upslope of each bikeable link.

    Bikeable links have FacilityType in config.bike_facility_types. Their
    vertices are sampled from the elevation raster (config.raster_file_path)
    and the slope is computed in a multiprocessing pool.

    Returns one row per bikeable link: "i", "j", "upslp" (average increase
    in slope along the link, or -1 when it cannot be computed).
    """
    # Filter bikeable links (remove freeways, ramps, transit-only facilities, centroid connectors)
    bike_network = model_links[
        model_links["FacilityType"].isin(config.bike_facility_types)
    ].copy()

    # Intersect elevation raster with all point features along each link
    logger.info("Elevation raster start")
    pts = point_query(bike_network, config.raster_file_path)
    logger.info("Elevation raster done")
    elev_dict = {}

    for i in range(len(pts)):
        link_id = bike_network.iloc[i].id
        elev_dict[link_id] = np.array(pts[i])

    # Calculate slope between points for all links
    # Each link is composed of multiple points, depending on line geometry and length
    # Slope is calculated in direction of link & only considers increases in slope
    link_ids = bike_network["id"].tolist()
    # init_pool sets module globals in each worker process only.
    bike_pool = mp.Pool(
        processes=config.number_of_pools,
        initializer=init_pool,
        initargs=(bike_network, elev_dict, config),
    )
    avg_upslope = bike_pool.map(
        calc_slope_parallel,
        link_ids,
    )

    bike_pool.close()
    bike_pool.join()

    # Slope is the average increase in slope across the link (upslope)
    bike_network["upslp"] = avg_upslope

    logger.info("Bike work done")
    return bike_network[["i", "j", "upslp"]]


def finalize_links(model_links, bike_slope):
    """Add the bike slope and rename id to link_id.

    Adds "upslp": joined from bike_slope on (i, j), 0 where there is no
    match; -1 on every link when bike_slope is None (bike network off).
    Renames "id" to "link_id". After a bike_slope join the index is reset
    (merge).
    """
    if bike_slope is not None:
        # Join slope to network
        model_links = model_links.merge(
            bike_slope[["i", "j", "upslp"]], on=["i", "j"], how="left"
        )
        model_links["upslp"] = model_links["upslp"].fillna(0)
    else:
        model_links = model_links.copy()
        model_links["upslp"] = -1

    model_links = model_links.rename(columns={"id": "link_id"})
    return model_links
