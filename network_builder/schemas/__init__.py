"""Pandera schemas for the tables passed between pipeline stages.

Each schema subclasses the one before it and adds only the columns its
stage adds (see the module docstrings). All use coerce=True and
strict=False: declared columns are required, extra columns are allowed
when validating.

A schema also lists every column later stages and writers use: after a
stage, its tables are trimmed to their schema's columns (plus, for
project routes, the config's project column lists: trim_to_schema,
config_columns), so a column that is used but not declared fails loudly
downstream.
"""

from network_builder.schemas.am_tables import Headways, ParkRideNodes, TazIndex, TransitStops
from network_builder.schemas.edges import (
    Edges,
    HOVEdges,
    HOVFlaggedEdges,
    ScenarioEdges,
    ThinnedEdges,
    WeaveEdges,
)
from network_builder.schemas.inputs import (
    InputJunctions,
    ProjectRoutes,
    TransitLines,
    TransitPoints,
    TransRefEdges,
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
    emme_extra_attributes,
    config_columns,
    directional_pairs,
    thin_compare_columns,
    trim_to_schema,
    validate_table,
)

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
    "INPUT_SCHEMAS", "KEYED_SCHEMAS", "schema_columns", "columns_with", "emme_extra_attributes", "thin_compare_columns", "directional_pairs",
    "validate_table", "DataError",
    "trim_to_schema", "config_columns",
    "Schemas", "SchemaFileError", "load_schemas", "schemas_for", "for_config",
]

from network_builder.schemas.custom import (  # noqa: E402  (needs the classes above)
    Schemas,
    SchemaFileError,
    for_config,
    load_schemas,
    schemas_for,
)
