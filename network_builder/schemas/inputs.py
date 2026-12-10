"""Schemas for the raw NetworkData input tables.

They include the columns NetworkData and the steps filter on, so a missing
or mistyped filter column is caught before the build starts (stage
00_validate_inputs).
"""

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries

from network_builder.schemas.edges import Edges
from network_builder.schemas.junctions import Junctions


class TransRefEdges(Edges):
    """network_data.gdf_TransRefEdges: all edges, before the in-service filter."""

    PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False, unique=True)
    InServiceDate: Series[int] = Field(description="First model year in service; projects can update it", nullable=False)
    ActiveLink: Series[int] = Field(description="Kept when > 0 and != 999", nullable=False)


class InputJunctions(Junctions):
    """network_data.gdf_Junctions: one row per PSRCjunctID."""

    PSRCjunctID: Series[int] = Field(description="PSRC junction ID", nullable=False, unique=True)


class TurnMovements(DataFrameModel):
    """network_data.gdf_TurnMovements (InServiceDate <= model year)."""

    TurnID: Series[int] = Field(nullable=False, unique=True)
    PSRCJunctID: Series[int] = Field(description="Junction of the turn", nullable=False)
    FrEdgeID: Series[int] = Field(description="From edge (PSRCEdgeID)", nullable=False)
    ToEdgeID: Series[int] = Field(description="To edge (PSRCEdgeID)", nullable=False)
    InServiceDate: Series[int] = Field(nullable=False)
    FunctionAM: Series[int] = Field(description="Turn penalty function", nullable=False)
    FunctionMD: Series[int] = Field(nullable=False)
    FunctionPM: Series[int] = Field(nullable=False)
    FunctionEV: Series[int] = Field(nullable=False)
    FunctionNI: Series[int] = Field(nullable=False)
    geometry: GeoSeries = Field(description="Turn point geometry")

    class Config:
        coerce = True
        strict = False


class TransitLines(DataFrameModel):
    """network_data.gdf_TransitLines (model year and transit version)."""

    LineID: Series[int] = Field(nullable=False, unique=True)
    Mode: Series[str] = Field(description="Emme transit mode", nullable=False)
    VehicleType: Series[int] = Field(description="Emme vehicle", nullable=False)
    Speed: Series[float] = Field(description="Emme line speed", nullable=False)
    Operator: Series[int] = Field(description="Emme line data3", nullable=False)
    Processing: Series[float] = Field(description="Emme line data1; null allowed (none in current data)", nullable=True)
    Description: Series[str] = Field(description="Emme line description (first 20 characters)", nullable=False)
    frequent: Series[int] = Field(description="Frequent-service flag", nullable=False, isin=[0, 1], metadata={"emme_extra": True})
    TransitType: Series[int] = Field(nullable=False, metadata={"emme_extra": True})
    InServiceDate: Series[int] = Field(nullable=False)
    Version: Series[int] = Field(description="Transit version", nullable=False)
    Headway_AM: Series[float] = Field(description="Minutes; 0 when not running", nullable=False, ge=0)
    Headway_MD: Series[float] = Field(nullable=False, ge=0)
    Headway_PM: Series[float] = Field(nullable=False, ge=0)
    Headway_EV: Series[float] = Field(nullable=False, ge=0)
    Headway_NI: Series[float] = Field(nullable=False, ge=0)
    geometry: GeoSeries = Field(description="Route line geometry")

    class Config:
        coerce = True
        strict = False


class TransitPoints(DataFrameModel):
    """network_data.gdf_TransitPoints (points of the selected lines)."""

    LineID: Series[int] = Field(nullable=False)
    PointOrder: Series[int] = Field(nullable=False, ge=1)
    PSRCJunctID: Series[int] = Field(description="Stop junction", nullable=False)
    NewNodeID: Series[int] = Field(description="PSRCJunctID + node_offset (set by build_context)", nullable=False)
    geometry: GeoSeries = Field(description="Stop point geometry")

    class Config:
        coerce = True
        strict = False


# Project attribute values: -1 (or null) means "no change from this project"
# (core/projects.py recodes -1 to NaN before updating the edges).
NO_CHANGE = -1


def project_attr(description="New value set by the project; -1 or null = no change"):
    """A directional attribute a project sets (an IJ/JI edge column):
    applied to the edges, and the latest project with a value wins."""
    return Field(
        description=description,
        nullable=True,
        ge=NO_CHANGE,
        metadata={"directional": True, "applied_to_edges": True, "latest_project_wins": True},
    )


class ProjectRoutes(DataFrameModel):
    """network_data.gdf_ProjectRoutes (projects in the scenario, in service).

    Field metadata (core/projects.py):
        applied_to_edges    - copied onto the edges the project covers
                              (directional ones swapped IJ <-> JI when the
                              edge runs against the project)
        latest_project_wins - when several projects cover an edge, the
                              latest one (InServiceDate) that is not -1 sets
                              it. The other applied columns (projRteID,
                              InServiceDate) take the latest project's.
    In every applied column -1 (or "-1") means no change to the edge;
    FacilityType is Change_Type as an int (99 removes the edge).
    The directional attributes are the IJ/JI edge columns that are not
    tolls.
    """

    projRteID: Series[int] = Field(nullable=False, unique=True, metadata={"applied_to_edges": True})
    intProjID: Series[int] = Field(nullable=False)
    version: Series[int] = Field(description="Projects version year", nullable=False)
    withEvents: Series[int] = Field(description="2 = park-and-ride project (zone_inputs)", nullable=False)
    InServiceDate: Series[int] = Field(nullable=False, metadata={"applied_to_edges": True})
    Change_Type: Series[str] = Field(description="Source of FacilityType (an integer code; -1 = no change); not empty or blank", nullable=False, str_matches=r"\s*\S", metadata={"latest_project_wins": True, "applied_to_edges": True})
    FacilityType: Series[int] = Field(nullable=False, metadata={"latest_project_wins": True, "applied_to_edges": True})
    Modes: Series[str] = Field(description="New modes; null = no change", nullable=True, metadata={"latest_project_wins": True, "applied_to_edges": True})
    Oneway: Series[float] = Field(description="New Oneway code; -1 or null = no change", nullable=True, isin=[NO_CHANGE, 0, 1, 2, 3], metadata={"applied_to_edges": True, "latest_project_wins": True})
    IJLanesGPAM: Series[float] = project_attr()
    IJLanesGPMD: Series[float] = project_attr()
    IJLanesGPPM: Series[float] = project_attr()
    IJLanesGPEV: Series[float] = project_attr()
    IJLanesGPNI: Series[float] = project_attr()
    JILanesGPAM: Series[float] = project_attr()
    JILanesGPMD: Series[float] = project_attr()
    JILanesGPPM: Series[float] = project_attr()
    JILanesGPEV: Series[float] = project_attr()
    JILanesGPNI: Series[float] = project_attr()
    IJLanesHOVAM: Series[float] = project_attr()
    IJLanesHOVMD: Series[float] = project_attr()
    IJLanesHOVPM: Series[float] = project_attr()
    IJLanesHOVEV: Series[float] = project_attr()
    IJLanesHOVNI: Series[float] = project_attr()
    JILanesHOVAM: Series[float] = project_attr()
    JILanesHOVMD: Series[float] = project_attr()
    JILanesHOVPM: Series[float] = project_attr()
    JILanesHOVEV: Series[float] = project_attr()
    JILanesHOVNI: Series[float] = project_attr()
    IJSpeedLimit: Series[float] = project_attr()
    JISpeedLimit: Series[float] = project_attr()
    IJVDFunc: Series[float] = project_attr()
    JIVDFunc: Series[float] = project_attr()
    IJLaneCapGP: Series[float] = project_attr()
    IJLaneCapHOV: Series[float] = project_attr()
    JILaneCapGP: Series[float] = project_attr()
    JILaneCapHOV: Series[float] = project_attr()
    IJLanesTR: Series[float] = project_attr()
    JILanesTR: Series[float] = project_attr()
    IJBikeType: Series[float] = project_attr()
    JIBikeType: Series[float] = project_attr()
    geometry: GeoSeries = Field(description="Project route geometry")

    class Config:
        coerce = True
        strict = False
