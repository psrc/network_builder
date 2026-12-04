"""Steps that run once per build, before the per-period loop."""

import numpy as np
import pandas as pd

from network_builder.core.hov_system import BuildHOVSystem
from network_builder.core.projects import FlagNetworkFromProjects
from network_builder.core.thin_network import ThinNetwork


# --------------------------------------------------------------------------- #
# Scenario edges
# --------------------------------------------------------------------------- #
def flag_edges_from_projects(network_data, config, logger):
    """Return the scenario edges, updated from projects.

    Used when config.update_network_from_projects is true. Wraps
    FlagNetworkFromProjects: edges covered by projects get the project's
    attributes, and "projRteID" is set to the updating project's id.
    """
    logger.info("Start updating network from projects")
    flagged_network = FlagNetworkFromProjects(
        network_data.gdf_TransRefEdges,
        network_data.gdf_ProjectRoutes,
        network_data.gdf_Junctions,
        config,
        logger
    )
    scenario_edges = flagged_network.scenario_edges
    logger.info("Finished updating network from projects")
    return scenario_edges


def filter_in_service_edges(network_data, config):
    """Return the scenario edges without projects.

    Used when config.update_network_from_projects is false. Keeps edges
    with InServiceDate <= model_year and 0 < ActiveLink != 999. Adds
    "projRteID" = 0.
    """
    scenario_edges = network_data.gdf_TransRefEdges.loc[
        (
            (network_data.gdf_TransRefEdges.InServiceDate <= config.model_year)
            & (network_data.gdf_TransRefEdges.ActiveLink > 0)
            & (network_data.gdf_TransRefEdges.ActiveLink != 999)
        )
    ]
    scenario_edges["projRteID"] = 0
    return scenario_edges


# --------------------------------------------------------------------------- #
# Thinning
# --------------------------------------------------------------------------- #
def nodes_from_turns(turns, edges):
    edge_list = turns.FrEdgeID.tolist() + turns.ToEdgeID.tolist()
    edges = edges[edges.PSRCEdgeID.isin(edge_list)]
    return list(set(edges.INode.tolist() + edges.JNode.tolist()))


def nodes_from_transit(transit_points):
    return list(set(transit_points.PSRCJunctID.tolist()))


def nodes_from_centroids(junctions, config):
    centroid_junctions = junctions[junctions.PSRCjunctID <= config.max_zone_number]
    return centroid_junctions.PSRCjunctID.tolist()


def retain_junctions(junctions):
    retain_junctions = junctions[junctions.JunctionType == 10]
    return retain_junctions.PSRCjunctID.tolist()


def nodes_from_edges(list_of_edges, edges, logger=None):
    edges = edges[edges.PSRCEdgeID.isin(list_of_edges)]
    if logger is not None:
        logger.info(" %s tolled edges: their end nodes are kept", len(edges))
    node_list = edges.INode.tolist() + edges.JNode.tolist()
    return list(set(node_list))


def get_potential_thin_nodes(edges):
    node_list = edges.INode.tolist() + edges.JNode.tolist()
    df = pd.DataFrame(pd.Series(node_list).value_counts())
    df.rename(columns={"count": "node_count"}, inplace=True)
    df = df[df.node_count == 2]
    return df.index.tolist()


def nodes_to_retain(edges, config, network_data, logger=None):
    junctions = retain_junctions(network_data.gdf_Junctions)
    centroids = nodes_from_centroids(network_data.gdf_Junctions, config)
    turn_nodes = nodes_from_turns(network_data.gdf_TurnMovements, edges)
    transit_nodes = nodes_from_transit(network_data.gdf_TransitPoints)
    edge_nodes = nodes_from_edges(network_data.df_tolls["PSRCEdgeID"].tolist(), edges, logger)
    return turn_nodes + centroids + transit_nodes + junctions + edge_nodes


def thin_network(edges, network_data, config, logger):
    """Merge chains of edges through nodes that are not retained.

    Retained nodes: turn-movement nodes, centroids (<= max_zone_number),
    transit stop nodes, junctions with JunctionType 10, and the ends of
    tolled edges. Only nodes with exactly two incident edges are thinned.

    Returns (thinned_edges, thinned_junctions):
      thinned_edges     - keeps intermediate_keep_columns + the directional
                          columns of the config's edge schema (lanes, tolls,
                          ...); merged edges get the combined
                          geometry and new INode/JNode. Adds "NewINode",
                          "NewJNode" (scenario node ids).
      thinned_junctions - junctions at the ends of thinned edges. Adds
                          "ScenarioNodeID" (EMME2nodeID if > 0, else
                          PSRCjunctID + node_offset).
    """
    logger.info("Start network thinning")
    start_edge_count = len(edges)
    retain_nodes = nodes_to_retain(edges, config, network_data, logger)
    potential_thin_nodes = get_potential_thin_nodes(edges)
    potential_thin_nodes = [x for x in potential_thin_nodes if x not in retain_nodes]
    logger.info(" %s Potential nodes to thin", len(potential_thin_nodes))
    thinned_network = ThinNetwork(
        edges, network_data.gdf_Junctions, potential_thin_nodes, logger, config
    )
    thinned_edges = thinned_network.thinned_edges_gdf
    thinned_junctions = thinned_network.thinned_junctions_gdf
    final_edge_count = len(thinned_edges)
    logger.info(
        "Network went from %s edges to %s." % (start_edge_count, final_edge_count)
    )
    logger.info("Finished thinning network")
    return thinned_edges, thinned_junctions


# --------------------------------------------------------------------------- #
# Turns
# --------------------------------------------------------------------------- #
def build_turns(edges, turn_movements, config, logger):
    """Return turn movements with i/j/k scenario node ids.

    Turns whose from or to edge is not in ``edges`` are logged and dropped.

    Returns the turn_movements columns plus, in front:
      "turn_id" - TurnID
      "i_node"  - (int) far end of the from-edge from the junction
      "j_node"  - (int) PSRCJunctID + node_offset
      "k_node"  - (int) far end of the to-edge from the junction
    """
    assert edges["PSRCEdgeID"].is_unique, (
        "PSRCEdgeID must be unique in scenario_edges to build turns"
    )
    edge_nodes = edges[["PSRCEdgeID", "NewINode", "NewJNode"]]
    turns = turn_movements[
        ["TurnID", "PSRCJunctID", "FrEdgeID", "ToEdgeID"]
    ].copy()
    turns["j_node"] = turns["PSRCJunctID"].astype(int) + config.node_offset

    # Turns whose from or to edge is not in the scenario network are dropped.
    from_missing = ~turns["FrEdgeID"].isin(edge_nodes["PSRCEdgeID"])
    to_missing = ~turns["ToEdgeID"].isin(edge_nodes["PSRCEdgeID"])
    for turn_id, fr_miss in zip(
        turns.loc[from_missing | to_missing, "TurnID"],
        from_missing[from_missing | to_missing],
    ):
        edge_end = "From" if fr_miss else "To"
        logger.warning("Warning: %s edge from Turn %s not found!" % (edge_end, turn_id))
    turns = turns.loc[~(from_missing | to_missing)]

    turns = turns.merge(
        edge_nodes.add_prefix("fr_"), how="left", left_on="FrEdgeID", right_on="fr_PSRCEdgeID"
    ).merge(
        edge_nodes.add_prefix("to_"), how="left", left_on="ToEdgeID", right_on="to_PSRCEdgeID"
    )
    # The node at the far end of each edge from the junction (j_node).
    turns["i_node"] = np.where(
        turns["fr_NewINode"] != turns["j_node"], turns["fr_NewINode"], turns["fr_NewJNode"]
    ).astype(int)
    turns["k_node"] = np.where(
        turns["to_NewINode"] != turns["j_node"], turns["to_NewINode"], turns["to_NewJNode"]
    ).astype(int)

    turn_df = turns.rename(columns={"TurnID": "turn_id"})[
        ["turn_id", "i_node", "j_node", "k_node"]
    ]
    turn_df = turn_df.merge(
        turn_movements, how="left", left_on="turn_id", right_on="TurnID"
    )
    return turn_df


# --------------------------------------------------------------------------- #
# HOV system
# --------------------------------------------------------------------------- #
def build_hov_system(edges, junctions, config, logger):
    """Flag HOV edges and build the managed-lane system.

    Returns a dict of plain tables:
      "edges"           - input edges. Adds "is_hov" (1 if any *LanesHOV*
                          column > 0, else 0) and "is_managed" (= 0).
      "hov_edges"       - copies of the is_hov edges, geometry shifted by
                          hov_shift_dist. Sets "is_managed" = 1; changes
                          "NewINode"/"NewJNode" to the HOV junction ids.
      "hov_junctions"   - junctions at the ends of HOV edges, geometry
                          shifted. Changes "ScenarioNodeID" to new ids
                          above the current maximum.
      "hov_weave_edges" - links from each GP junction to its HOV junction
                          ("NewINode" GP end, "NewJNode" HOV end).
    """
    edges = edges.copy()
    # flag links that are HOV
    hov_columns = [col for col in edges.columns if "LanesHOV" in col]
    edges["is_hov"] = edges[hov_columns].sum(axis=1)
    edges["is_hov"] = np.where(edges["is_hov"] > 0, 1, 0)
    edges["is_managed"] = 0

    hov_system = BuildHOVSystem(edges, junctions, logger, config)
    return {
        "edges": edges,
        "hov_edges": hov_system.hov_edges,
        "hov_junctions": hov_system.hov_junctions,
        "hov_weave_edges": hov_system.hov_weave_edges,
    }
