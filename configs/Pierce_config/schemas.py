"""Pierce's schemas (config.yaml schema_file, or run --schema PATH).

Written out in full from the package's (network_builder/schemas), so each
stage's columns are explicit here. Differences from the package's edges:
bike facilities instead of bike types, Channelization (add_channelization:
Emme num_lanes = lanes + Channelization), and Processing_x instead of
Processing (the mode_attributes table, with its own Processing, is merged
in); the links keep it too. Projects set the bike facilities. Every other
table is the package's.
See network_builder/schemas/custom.py.
"""

from typing import Optional

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries

import network_builder.schemas as base
from network_builder.schemas.edges import ONEWAY_CODES
from network_builder.schemas.inputs import NO_CHANGE, project_attr


class Edges(DataFrameModel):
    """Pierce edge columns, for AM, MD, PM, EV and NI.

    Thinning carries these columns through (+ PSRCEdgeID, projRteID of
    ScenarioEdges; optional ones when present). Declared columns
    are required and non-nullable; other columns are allowed when
    validating (strict=False) but dropped after the stage (see
    pipeline.runner). Types are coerced before checks run.
    """

    # ========== REQUIRED STATIC COLUMNS ==========
    INode: Series[int] = Field(description="From node ID", metadata={"directional": False, "thin_compare": False})
    JNode: Series[int] = Field(description="To node ID", metadata={"directional": False, "thin_compare": False})
    FacilityType: Series[int] = Field(description="Facility type; 99 marks an edge removed by a project", metadata={"directional": False, "thin_compare": True})
    LinkType: Series[int] = Field(description="Link type (Emme link type)", metadata={"directional": False, "thin_compare": True})
    PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False)

    # ========== ADDITIONAL STATIC COLUMNS ==========
    NewFacilityType: Series[int] = Field(description="New facility type (Emme ul3)", metadata={"directional": False, "thin_compare": True}, nullable=False)
    Oneway: Series[int] = Field(description="One-way indicator", metadata={"directional": False, "thin_compare": True}, nullable=False, isin=ONEWAY_CODES)
    CountID: Series[int] = Field(description="Count ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
    CountyID: Series[int] = Field(description="County ID", metadata={"directional": False, "thin_compare": True}, nullable=False)
    Modes: Series[str] = Field(description="Allowed modes (Emme mode letters)", metadata={"directional": False, "thin_compare": True}, nullable=False)
    CorridorID: Series[int] = Field(description="Corridor ID", metadata={"directional": False, "thin_compare": False}, nullable=False)
    FGTS: Series[int] = Field(description="Freight and goods transportation system class", metadata={"directional": False, "thin_compare": False}, nullable=False)

    # ========== DIRECTIONAL - GP LANES ==========
    IJLanesGPAM: Series[float] = Field(description="IJ GP lanes - AM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesGPMD: Series[float] = Field(description="IJ GP lanes - MD", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesGPPM: Series[float] = Field(description="IJ GP lanes - PM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesGPEV: Series[float] = Field(description="IJ GP lanes - EV", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesGPNI: Series[float] = Field(description="IJ GP lanes - NI", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesGPAM: Series[float] = Field(description="JI GP lanes - AM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesGPMD: Series[float] = Field(description="JI GP lanes - MD", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesGPPM: Series[float] = Field(description="JI GP lanes - PM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesGPEV: Series[float] = Field(description="JI GP lanes - EV", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesGPNI: Series[float] = Field(description="JI GP lanes - NI", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)

    # ========== DIRECTIONAL - HOV LANES ==========
    IJLanesHOVAM: Series[float] = Field(description="IJ HOV lanes - AM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesHOVMD: Series[float] = Field(description="IJ HOV lanes - MD", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesHOVPM: Series[float] = Field(description="IJ HOV lanes - PM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesHOVEV: Series[float] = Field(description="IJ HOV lanes - EV", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    IJLanesHOVNI: Series[float] = Field(description="IJ HOV lanes - NI", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesHOVAM: Series[float] = Field(description="JI HOV lanes - AM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesHOVMD: Series[float] = Field(description="JI HOV lanes - MD", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesHOVPM: Series[float] = Field(description="JI HOV lanes - PM", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesHOVEV: Series[float] = Field(description="JI HOV lanes - EV", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesHOVNI: Series[float] = Field(description="JI HOV lanes - NI", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)

    # ========== DIRECTIONAL - SPEED LIMITS ==========
    IJSpeedLimit: Series[float] = Field(description="IJ speed limit", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JISpeedLimit: Series[float] = Field(description="JI speed limit", metadata={"directional": True, "thin_compare": True}, nullable=False)

    # ========== DIRECTIONAL - VD FUNCTION ==========
    IJVDFunc: Series[int] = Field(description="IJ volume-delay function", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JIVDFunc: Series[int] = Field(description="JI volume-delay function", metadata={"directional": True, "thin_compare": True}, nullable=False)

    # ========== DIRECTIONAL - LANE CAPACITY GP ==========
    IJLaneCapGP: Series[float] = Field(description="IJ GP lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JILaneCapGP: Series[float] = Field(description="JI GP lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)

    # ========== DIRECTIONAL - LANE CAPACITY HOV ==========
    IJLaneCapHOV: Series[float] = Field(description="IJ HOV lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JILaneCapHOV: Series[float] = Field(description="JI HOV lane capacity", metadata={"directional": True, "thin_compare": True}, nullable=False)

    # ========== DIRECTIONAL - BIKE TYPE ==========

    # ========== DIRECTIONAL - TRANSIT LANES ==========
    IJLanesTR: Series[float] = Field(description="IJ transit lanes", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)
    JILanesTR: Series[float] = Field(description="JI transit lanes", metadata={"directional": True, "thin_compare": True, "stop_on_failure": True}, nullable=False, ge=0)

    # ========== TOLL - SOV ==========
    IJtollSOVAM: Series[float] = Field(description="IJ toll SOV - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollSOVMD: Series[float] = Field(description="IJ toll SOV - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollSOVPM: Series[float] = Field(description="IJ toll SOV - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollSOVEV: Series[float] = Field(description="IJ toll SOV - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollSOVNI: Series[float] = Field(description="IJ toll SOV - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollSOVAM: Series[float] = Field(description="JI toll SOV - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollSOVMD: Series[float] = Field(description="JI toll SOV - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollSOVPM: Series[float] = Field(description="JI toll SOV - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollSOVEV: Series[float] = Field(description="JI toll SOV - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollSOVNI: Series[float] = Field(description="JI toll SOV - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== TOLL - HOV2 ==========
    IJtollHOV2AM: Series[float] = Field(description="IJ toll HOV2 - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV2MD: Series[float] = Field(description="IJ toll HOV2 - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV2PM: Series[float] = Field(description="IJ toll HOV2 - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV2EV: Series[float] = Field(description="IJ toll HOV2 - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV2NI: Series[float] = Field(description="IJ toll HOV2 - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV2AM: Series[float] = Field(description="JI toll HOV2 - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV2MD: Series[float] = Field(description="JI toll HOV2 - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV2PM: Series[float] = Field(description="JI toll HOV2 - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV2EV: Series[float] = Field(description="JI toll HOV2 - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV2NI: Series[float] = Field(description="JI toll HOV2 - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== TOLL - HOV3 ==========
    IJtollHOV3AM: Series[float] = Field(description="IJ toll HOV3 - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV3MD: Series[float] = Field(description="IJ toll HOV3 - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV3PM: Series[float] = Field(description="IJ toll HOV3 - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV3EV: Series[float] = Field(description="IJ toll HOV3 - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollHOV3NI: Series[float] = Field(description="IJ toll HOV3 - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV3AM: Series[float] = Field(description="JI toll HOV3 - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV3MD: Series[float] = Field(description="JI toll HOV3 - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV3PM: Series[float] = Field(description="JI toll HOV3 - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV3EV: Series[float] = Field(description="JI toll HOV3 - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollHOV3NI: Series[float] = Field(description="JI toll HOV3 - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== TOLL - TRUCK LIGHT ==========
    IJtollTrkLtAM: Series[float] = Field(description="IJ toll truck light - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkLtMD: Series[float] = Field(description="IJ toll truck light - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkLtPM: Series[float] = Field(description="IJ toll truck light - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkLtEV: Series[float] = Field(description="IJ toll truck light - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkLtNI: Series[float] = Field(description="IJ toll truck light - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkLtAM: Series[float] = Field(description="JI toll truck light - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkLtMD: Series[float] = Field(description="JI toll truck light - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkLtPM: Series[float] = Field(description="JI toll truck light - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkLtEV: Series[float] = Field(description="JI toll truck light - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkLtNI: Series[float] = Field(description="JI toll truck light - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== TOLL - TRUCK MEDIUM ==========
    IJtollTrkMedAM: Series[float] = Field(description="IJ toll truck medium - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkMedMD: Series[float] = Field(description="IJ toll truck medium - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkMedPM: Series[float] = Field(description="IJ toll truck medium - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkMedEV: Series[float] = Field(description="IJ toll truck medium - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkMedNI: Series[float] = Field(description="IJ toll truck medium - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkMedAM: Series[float] = Field(description="JI toll truck medium - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkMedMD: Series[float] = Field(description="JI toll truck medium - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkMedPM: Series[float] = Field(description="JI toll truck medium - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkMedEV: Series[float] = Field(description="JI toll truck medium - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkMedNI: Series[float] = Field(description="JI toll truck medium - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== TOLL - TRUCK HEAVY ==========
    IJtollTrkHvyAM: Series[float] = Field(description="IJ toll truck heavy - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkHvyMD: Series[float] = Field(description="IJ toll truck heavy - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkHvyPM: Series[float] = Field(description="IJ toll truck heavy - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkHvyEV: Series[float] = Field(description="IJ toll truck heavy - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    IJtollTrkHvyNI: Series[float] = Field(description="IJ toll truck heavy - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkHvyAM: Series[float] = Field(description="JI toll truck heavy - AM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkHvyMD: Series[float] = Field(description="JI toll truck heavy - MD", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkHvyPM: Series[float] = Field(description="JI toll truck heavy - PM", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkHvyEV: Series[float] = Field(description="JI toll truck heavy - EV", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)
    JItollTrkHvyNI: Series[float] = Field(description="JI toll truck heavy - NI", metadata={"directional": True, "thin_compare": True, "toll": True}, nullable=False)

    # ========== PIERCE COLUMNS ==========
    IJBikeFacility: Optional[Series[int]] = Field(description="IJ bike facility", metadata={"directional": True, "thin_compare": True}, nullable=False)
    JIBikeFacility: Optional[Series[int]] = Field(description="JI bike facility", metadata={"directional": True, "thin_compare": True}, nullable=False)
    Channelization: Optional[Series[float]] = Field(description="Extra lanes added in Emme when config.add_channelization", metadata={"thin_compare": True}, nullable=False, ge=0)
    Processing_x: Optional[Series[int]] = Field(description="Processing code of the edge, when mode_attributes also has one", metadata={"thin_compare": True}, nullable=False)
    geometry: GeoSeries = Field(description="Edge line geometry", metadata={"directional": False, "thin_compare": False})

    class Config:
        coerce = True
        strict = False


class ScenarioEdges(Edges):
    """Edges in service in the model year (01/02). One row per PSRCEdgeID."""

    PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False, unique=True)
    projRteID: Series[int] = Field(description="Project route that updated the edge; 0 if none", metadata={"directional": False, "thin_compare": True}, nullable=False, ge=0)


class ThinnedEdges(ScenarioEdges):
    """Edges after thinning (03): chains through unretained nodes merged."""

    NewINode: Series[int] = Field(description="Scenario node id of the I end", metadata={"directional": False, "thin_compare": False}, nullable=False)
    NewJNode: Series[int] = Field(description="Scenario node id of the J end", metadata={"directional": False, "thin_compare": False}, nullable=False)


class HOVFlaggedEdges(ThinnedEdges):
    """Edges after the HOV system is built (06)."""

    is_hov: Series[int] = Field(description="1 if any LanesHOV column > 0", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[0, 1])
    is_managed: Series[int] = Field(description="1 on the shifted managed-lane copies, 0 on GP edges", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[0, 1])


class HOVEdges(HOVFlaggedEdges):
    """Managed-lane copies of the HOV edges (hov_tables["hov_edges"])."""

    is_hov: Series[int] = Field(description="1 if any LanesHOV column > 0", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[1])
    is_managed: Series[int] = Field(description="Always 1 on managed-lane copies", metadata={"directional": False, "thin_compare": False}, nullable=False, isin=[1])


class TransRefEdges(Edges):
    """network_data.gdf_TransRefEdges: all edges, before the in-service filter."""

    PSRCEdgeID: Series[int] = Field(description="PSRC edge ID", metadata={"directional": False, "thin_compare": False, "key": True}, nullable=False, unique=True)
    InServiceDate: Series[int] = Field(description="First model year in service; projects can update it", nullable=False)
    ActiveLink: Series[int] = Field(description="Kept when > 0 and != 999", nullable=False)


class ProjectRoutes(DataFrameModel):
    """network_data.gdf_ProjectRoutes (projects in the scenario, in service).

    The directional attributes (field metadata directional: the IJ/JI edge
    columns that are not tolls) and Oneway are the new values a project
    sets on the edges it covers; -1 or null = no change.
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
    IJBikeFacility: Optional[Series[float]] = project_attr()
    JIBikeFacility: Optional[Series[float]] = project_attr()
    geometry: GeoSeries = Field(description="Project route geometry")

    class Config:
        coerce = True
        strict = False


# The links keep the edges' Processing_x; the link chain is written out
# in full so the columns stay in the package's order.
class ModelLinks(DataFrameModel):
    """One row per directed Emme link (12); Processing_x instead of Processing.

    The Emme link attributes (metadata emme: created empty on the edges,
    then set by BuildScenarioLinks), then the edge columns the links keep,
    then id; all written to the edges shapefile in this order. Optional
    columns (Channelization) are kept when the edges have them.
    """

    id: Series[str] = Field(description='Link id, "i-j"', nullable=False, unique=True, metadata={"key": True})
    direction: Series[int] = Field(description="Constant 1 (config standard_links.direction)", nullable=False, metadata={"emme": True})
    i: Series[int] = Field(description="From node (Emme node id)", nullable=False, metadata={"emme": True})
    j: Series[int] = Field(description="To node (Emme node id)", nullable=False, metadata={"emme": True})
    length: Series[float] = Field(description="Length in miles", nullable=False, ge=0, metadata={"emme": True})
    modes: Series[str] = Field(description="Emme mode letters", nullable=False, metadata={"emme": True})
    type: Series[int] = Field(description="Emme link type", nullable=False, metadata={"emme": True})
    lanes: Series[float] = Field(description="Lanes in this direction and period", nullable=False, ge=0, metadata={"emme": True, "stop_on_failure": True})
    vdf: Series[int] = Field(description="Volume-delay function", nullable=False, metadata={"emme": True})
    ul1: Series[float] = Field(description="Lane capacity (IJLaneCapGP)", nullable=False, metadata={"emme": True})
    ul2: Series[float] = Field(description="Speed limit (IJSpeedLimit)", nullable=False, metadata={"emme": True})
    ul3: Series[float] = Field(description="NewFacilityType", nullable=False, metadata={"emme": True})
    toll1: Series[float] = Field(description="SOV toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    toll2: Series[float] = Field(description="HOV2 toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    toll3: Series[float] = Field(description="HOV3 toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    trkc1: Series[float] = Field(description="Light truck toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    trkc2: Series[float] = Field(description="Medium truck toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    trkc3: Series[float] = Field(description="Heavy truck toll", nullable=False, metadata={"emme_extra": True, "emme": True})
    ttf: Series[float] = Field(description="Transit time function (from IJLanesTR); null on weave links", nullable=True, metadata={"emme_extra": True, "emme": True})
    geometry: GeoSeries = Field(description="Link line geometry, in the link direction")
    PSRCEdgeID: Series[float] = Field(description="Source edge; null on weave links", nullable=True)
    FacilityType: Series[int] = Field(description="Facility type", nullable=False, metadata={"emme_extra": True})
    Processing_x: Series[float] = Field(description="Processing code of the edge (Processing_x); on weave links the GP junction's, null when it has none", nullable=True)
    projRteID: Series[float] = Field(description="Updating project; null on weave links", nullable=True)
    CountID: Series[float] = Field(description="Count ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    CountyID: Series[float] = Field(description="County ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    CorridorID: Series[float] = Field(description="Corridor ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    FGTS: Series[float] = Field(description="Freight class; null on weave links", nullable=True, metadata={"emme_extra": True})
    is_managed: Series[float] = Field(description="1 on managed lanes, 0 on GP; null on weave links", nullable=True, isin=[0, 1], metadata={"emme_extra": True})
    bkfac: Series[float] = Field(description="Bike facility; null on weave links", nullable=True, metadata={"emme_extra": True})
    Channelization: Optional[Series[float]] = Field(description="Extra lanes when config.add_channelization (null on weave links)", nullable=True, ge=0, metadata={"emme_extra": True})

    class Config:
        coerce = True
        strict = False


class WeightedLinks(ModelLinks):
    """Links with the transit tracing weight (13)."""

    weight: Series[float] = Field(
        description="Geometric length (feet), halved on managed links",
        nullable=False,
        ge=0,
    )


class FinalLinks(WeightedLinks):
    """Links as written to the shapefiles and Emme (23).

    The id column is renamed to link_id: declared by overriding ``id`` with
    an alias, since a subclass cannot drop an inherited column.
    """

    id: Series[str] = Field(alias="link_id", description='Link id, "i-j"', nullable=False, unique=True, metadata={"key": True})
    upslp: Series[float] = Field(
        description="Average upslope; -1 when the bike network is off or the slope cannot be computed",
        nullable=False,
        ge=-1,
        metadata={"emme_extra": True},
    )


class TransitLines(base.TransitLines):
    """frequent is not an Emme extra attribute here."""

    frequent: Series[int] = Field(description="Frequent-service flag", nullable=False, isin=[0, 1])
