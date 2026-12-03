"""Steps that run once per time period."""

import numpy as np
import pandas as pd

from network_builder.core.scenario_links import BuildScenarioLinks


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
      model_links - one row per directed link. Adds the Emme link columns
                    (config.emme_link_columns: direction, i, j, length,
                    modes, type, lanes, vdf, ul1-ul3, toll1-toll3,
                    trkc1-trkc3, ttf), "id" ("i-j"), "bkfac"; IJ/JI
                    attributes are swapped on reverse links.
      model_nodes - adds the Emme node columns (config.emme_node_columns),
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
