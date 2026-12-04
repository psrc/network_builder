"""Pandera schemas for the tables passed between pipeline stages.

Each schema subclasses the one before it and adds only the columns its
stage adds (see the module docstrings). All use coerce=True and
strict=False: declared columns are required, extra columns are allowed
when validating.

A schema also lists every column later stages and writers use: after a
stage, its tables are trimmed to their schema's columns plus any column
the config's column lists name (trim_to_schema, config_columns), so a
column that is used but not declared fails loudly downstream.
"""

from network_builder.schemas.am_tables import Headways, ParkRideNodes, TazIndex, TransitStops
from network_builder.schemas.edge_family import (
    DEFAULT as _DEFAULT_EDGES,
    DEFAULT_TIME_PERIODS,
    EdgeSchemas,
    edge_schemas_for,
    for_config,
    make_edge_schemas,
)
from network_builder.schemas.edges import EdgeColumns, WeaveEdges
from network_builder.schemas.inputs import (
    InputJunctions,
    ProjectRouteColumns,
    TransitLines,
    TransitPoints,
    TurnMovements,
)
from network_builder.schemas.junctions import HOVJunctions, Junctions, ThinnedJunctions
from network_builder.schemas.links import (
    FinalLinks,
    ModelLinks,
    ModelNodes,
    ModelTurns,
    TransitSegments,
    WeightedLinks,
)
from network_builder.schemas.validate import (
    DataError,
    columns_with,
    config_columns,
    directional_pairs,
    thin_compare_columns,
    trim_to_schema,
    validate_table,
)

# The edge classes for the default periods (AM, MD, PM, EV, NI) and no
# region columns. Stages declare these; the pipeline validates with the
# config's own classes (for_config).
Edges = _DEFAULT_EDGES.Edges
ScenarioEdges = _DEFAULT_EDGES.ScenarioEdges
ThinnedEdges = _DEFAULT_EDGES.ThinnedEdges
HOVFlaggedEdges = _DEFAULT_EDGES.HOVFlaggedEdges
HOVEdges = _DEFAULT_EDGES.HOVEdges
TransRefEdges = _DEFAULT_EDGES.TransRefEdges
ProjectRoutes = _DEFAULT_EDGES.ProjectRoutes

# NetworkData attribute -> schema, validated by stage 00_validate_inputs.
INPUT_SCHEMAS = {
    "gdf_TransRefEdges": TransRefEdges,
    "gdf_Junctions": InputJunctions,
    "gdf_TurnMovements": TurnMovements,
    "gdf_TransitLines": TransitLines,
    "gdf_TransitPoints": TransitPoints,
    "gdf_ProjectRoutes": ProjectRoutes,
}

# Dicts of tables (declared with schema None on a stage), validated per key.
KEYED_SCHEMAS = {
    # hov_tables["edges"] is ctx.edges, validated as such (HOVFlaggedEdges).
    "hov_tables": {
        "hov_edges": HOVEdges,
        "hov_junctions": HOVJunctions,
        "hov_weave_edges": WeaveEdges,
    },
    # The NetworkData input tables (stage 00_validate_inputs).
    "network_data": INPUT_SCHEMAS,
}


def schema_columns(model):
    """Column names of a schema, inherited fields included, in order."""
    return list(model.to_schema().columns)


__all__ = [
    "Edges", "ScenarioEdges", "ThinnedEdges", "HOVFlaggedEdges", "HOVEdges", "WeaveEdges",
    "Junctions", "ThinnedJunctions", "HOVJunctions",
    "ModelLinks", "WeightedLinks", "FinalLinks", "ModelNodes", "ModelTurns", "TransitSegments",
    "TazIndex", "ParkRideNodes", "Headways", "TransitStops",
    "TransRefEdges", "InputJunctions", "TurnMovements", "TransitLines", "TransitPoints",
    "ProjectRoutes",
    "INPUT_SCHEMAS", "KEYED_SCHEMAS", "schema_columns", "columns_with", "thin_compare_columns", "directional_pairs",
    "validate_table", "DataError",
    "trim_to_schema", "config_columns",
    "EdgeColumns", "ProjectRouteColumns", "EdgeSchemas", "DEFAULT_TIME_PERIODS",
    "make_edge_schemas", "edge_schemas_for", "for_config",
]
