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

    InServiceDate: Series[int] = Field(description="First model year in service", nullable=False)
    OutServiceDate: Series[int] = Field(description="Last model year in service", nullable=False)
    ActiveLink: Series[int] = Field(description="Kept when > 0 and != 999", nullable=False)


class InputJunctions(Junctions):
    """network_data.gdf_Junctions."""


class TurnMovements(DataFrameModel):
    """network_data.gdf_TurnMovements (InServiceDate <= model year)."""

    TurnID: Series[int] = Field(nullable=False, unique=True)
    PSRCJunctID: Series[int] = Field(description="Junction of the turn", nullable=False)
    FrEdgeID: Series[int] = Field(description="From edge (PSRCEdgeID)", nullable=False)
    ToEdgeID: Series[int] = Field(description="To edge (PSRCEdgeID)", nullable=False)
    InServiceDate: Series[int] = Field(nullable=False)
    OutServiceDate: Series[int] = Field(nullable=False)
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
    TransitType: Series[int] = Field(nullable=False)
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


class ProjectRoutes(DataFrameModel):
    """network_data.gdf_ProjectRoutes (projects in the scenario, in service)."""

    projRteID: Series[int] = Field(nullable=False, unique=True)
    intProjID: Series[int] = Field(nullable=False)
    version: Series[int] = Field(description="Projects version year", nullable=False)
    InServiceDate: Series[int] = Field(nullable=False)
    Change_Type: Series[str] = Field(description="Source of FacilityType", nullable=False)
    FacilityType: Series[int] = Field(nullable=False)
    Oneway: Series[int] = Field(nullable=False, isin=[0, 1, 2, 3])
    geometry: GeoSeries = Field(description="Project route geometry")

    class Config:
        coerce = True
        strict = False
