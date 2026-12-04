"""Edge schemas: the scenario edges from the input through the HOV system.

The edge classes are built by schemas.edge_family.make_edge_schemas from
the config's time periods and the region's extra columns:

    Edges -> ScenarioEdges (+projRteID) -> ThinnedEdges (+NewINode, NewJNode)
          -> HOVFlaggedEdges (+is_hov, is_managed) -> HOVEdges (is_managed == 1)

This module holds their parts: EdgeColumns, the columns every region and
period has, and the columns each later stage adds. WeaveEdges (GP junction
to HOV junction connectors) are junction rows with a few edge columns, so
they have their own small schema, the same for every config.

Field metadata:
    directional     - an IJ/JI attribute, swapped on reverse links (every
                      IJ column has its JI partner)
    thin_compare    - compared when deciding whether two edges can be merged
                      (thin_compare_columns); optional columns are compared
                      when the edges have them
    toll            - a toll column, read from the mode tolls table
    key             - identifies a row in error reports (PSRCEdgeID)
    stop_on_failure - a failing value stops the build, even in warn mode
                      (lane counts: a negative count is a data error)
"""

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries

# Oneway codes: 0 and 1 IJ or reversible, 2 two-way, 3 JI only
# (see core/projects.py).  Weave edges are 2.
ONEWAY_CODES = [0, 1, 2, 3]


class EdgeColumns(DataFrameModel):
    """The edge columns every region has, whatever its time periods.

    make_edge_schemas adds the per-period lane and toll columns and the
    region's extra columns (edge_columns.yaml) to make Edges. Declared
    columns are required and non-nullable; other columns are allowed when
    validating (strict=False) but dropped after the stage (see
    pipeline.runner). Types are coerced before checks run.
    """

    # ========== STATIC COLUMNS ==========
    INode: Series[int] = Field(description="From node ID", metadata={"directional": False, "thin_compare": False})
    JNode: Series[int] = Field(description="To node ID", metadata={"directional": False, "thin_compare": False})
    FacilityType: Series[int] = Field(description="Facility type; 99 marks an edge removed by a project", metadata={"directional": False, "thin_compare": True})
    LinkType: Series[int] = Field(description="Link type (Emme link type)", metadata={"directional": False, "thin_compare": True})
    PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False)
    NewFacilityType: Series[int] = Field(description="New facility type (Emme ul3)", metadata={"directional": False, "thin_compare": True}, nullable=False)
    Oneway: Series[int] = Field(description="One-way indicator", metadata={"directional": False, "thin_compare": True}, nullable=False, isin=ONEWAY_CODES)
    CountID: Series[int] = Field(description="Count ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
    CountyID: Series[int] = Field(description="County ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
    Processing: Series[int] = Field(description="Processing code (external stations: Processing / 1000)", metadata={"directional": False, "thin_compare": True}, nullable=False)
    Modes: Series[str] = Field(description="Allowed modes (Emme mode letters)", metadata={"directional": False, "thin_compare": True}, nullable=False)
    CorridorID: Series[int] = Field(description="Corridor ID", metadata={"directional": False, "thin_compare": False}, nullable=False)
    FGTS: Series[int] = Field(description="Freight and goods transportation system class", metadata={"directional": False, "thin_compare": False}, nullable=False)

    # ========== DIRECTIONAL, NOT BY PERIOD ==========
    IJSpeedLimit: Series[float] = Field(description="IJ speed limit", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JISpeedLimit: Series[float] = Field(description="JI speed limit", metadata={"directional": True, "thin_compare": True}, nullable=False)
    IJVDFunc: Series[int] = Field(description="IJ volume-delay function", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JIVDFunc: Series[int] = Field(description="JI volume-delay function", metadata={"directional": True, "thin_compare": True}, nullable=False)
    IJLaneCapGP: Series[float] = Field(description="IJ GP lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JILaneCapGP: Series[float] = Field(description="JI GP lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    IJLaneCapHOV: Series[float] = Field(description="IJ HOV lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JILaneCapHOV: Series[float] = Field(description="JI HOV lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    IJLanesTR: Series[float] = Field(description="IJ transit lanes", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesTR: Series[float] = Field(description="JI transit lanes", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)

    geometry: GeoSeries = Field(description="Edge line geometry", metadata={"directional": False, "thin_compare": False})

    class Config:
        coerce = True
        strict = False


# The columns each stage adds: {column: (annotation, Field)}. Functions, so
# every generated class gets its own Field objects.
def scenario_edge_fields():
    """ScenarioEdges: edges in service in the model year (01/02); one row
    per PSRCEdgeID."""
    return {
        "PSRCEdgeID": (Series[int], Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False, unique=True)),
        "projRteID": (Series[int], Field(description="Project route that updated the edge; 0 if none", metadata={"directional": False, "thin_compare": True}, nullable=False, ge=0)),
    }


def thinned_edge_fields():
    """ThinnedEdges: edges after thinning (03); chains through unretained
    nodes merged."""
    return {
        "NewINode": (Series[int], Field(description="Scenario node id of the I end", metadata={"directional": False, "thin_compare": False}, nullable=False)),
        "NewJNode": (Series[int], Field(description="Scenario node id of the J end", metadata={"directional": False, "thin_compare": False}, nullable=False)),
    }


def hov_flagged_edge_fields():
    """HOVFlaggedEdges: edges after the HOV system is built (06)."""
    return {
        "is_hov": (Series[int], Field(description="1 if any LanesHOV column > 0", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[0, 1])),
        "is_managed": (Series[int], Field(description="1 on the shifted managed-lane copies, 0 on GP edges", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[0, 1])),
    }


def hov_edge_fields():
    """HOVEdges: managed-lane copies of the HOV edges (hov_tables["hov_edges"])."""
    return {
        "is_hov": (Series[int], Field(description="1 if any LanesHOV column > 0", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[1])),
        "is_managed": (Series[int], Field(description="Always 1 on managed-lane copies", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[1])),
    }


class WeaveEdges(DataFrameModel):
    """Connectors from a GP junction to its HOV junction (hov_tables["hov_weave_edges"]).

    Built from junction rows; only the columns the period network reads are
    kept (their Emme attributes come from config.weave_links).
    """

    NewINode: Series[int] = Field(description="GP junction scenario node id", nullable=False)
    NewJNode: Series[int] = Field(description="HOV junction scenario node id", nullable=False)
    FacilityType: Series[int] = Field(description="98 for weave links", nullable=False, isin=[98])
    Oneway: Series[int] = Field(description="Always 2 (two-way)", nullable=False, isin=ONEWAY_CODES)
    Modes: Series[str] = Field(description="Modes of the GP junction", nullable=False)
    Processing: Series[float] = Field(description="Processing code of the GP junction; null when it has none", nullable=True)
    geometry: GeoSeries = Field(description="Line from the GP junction to the HOV junction")

    class Config:
        coerce = True
        strict = False
