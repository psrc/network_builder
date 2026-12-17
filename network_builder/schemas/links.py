"""Schemas for the directed Emme network built per time period.

A new family starts here because the grain changes from undirected edges
to directed i/j links:

    ModelLinks (BuildScenarioLinks) -> WeightedLinks (+weight)
        -> FinalLinks (+upslp; id is written as link_id)

and ModelNodes, ModelTurns and TransitSegments.

Links built from weave edges have no edge attributes, so the columns taken
from the edges (PSRCEdgeID, projRteID, is_managed, ttf, bkfac, ...) are
nullable here.
"""

from typing import Optional

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries

from network_builder.schemas.inputs import TurnMovements


class ModelLinks(DataFrameModel):
    """One row per directed Emme link (12).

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
    PSRCEdgeID: Series[float] = Field(description="Source edge; null on weave links", nullable=True, metadata={"emme_extra": True})
    FacilityType: Series[int] = Field(description="Facility type", nullable=False, metadata={"emme_extra": True})
    Processing: Series[float] = Field(description="Processing code; on weave links the GP junction's, null when it has none", nullable=True)
    projRteID: Series[float] = Field(description="Updating project; null on weave links", nullable=True)
    CountID: Series[float] = Field(description="Count ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    CountyID: Series[float] = Field(description="County ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    CorridorID: Series[float] = Field(description="Corridor ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    StateRoute: Series[int] = Field(description="State Route ID; null on weave links", nullable=True, metadata={"emme_extra": True})
    FGTS: Series[float] = Field(description="Freight class; null on weave links", nullable=True, metadata={"emme_extra": True})
    is_managed: Series[float] = Field(description="1 on managed lanes, 0 on GP; null on weave links", nullable=True, isin=[0, 1], metadata={"emme_extra": True})
    bkfac: Series[float] = Field(description="Bike facility; null on weave links", nullable=True, metadata={"emme_extra": True})
    Channelization: Optional[Series[float]] = Field(description="Extra lanes when config.add_channelization (null on weave links)", nullable=True, ge=0)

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


class ModelNodes(DataFrameModel):
    """One row per Emme node (12): these columns, in this order (the ones
    the junctions lack are created empty)."""

    is_zone: Series[int] = Field(description="1 for zone centroids", nullable=False, isin=[0, 1])
    i: Series[int] = Field(description="Emme node id (ScenarioNodeID)", nullable=False, unique=True)
    JunctionType: Series[int] = Field(description="Junction type; 10 is always kept when thinning", nullable=False, metadata={"emme_extra": True})
    Processing: Series[float] = Field(description="Processing code of the junction (external stations); null when it has none", nullable=True)
    P_RStalls: Series[float] = Field(description="Park-and-ride stalls; null when the node is not a lot", nullable=True)
    PSRCjunctID: Series[int] = Field(description="Source junction", nullable=False)
    lr_walk: Series[float] = Field(description="Emme node extra attribute; filled when loading Emme", nullable=True, metadata={"emme_extra": True})
    hdwfr: Series[float] = Field(description="Emme node extra attribute; filled when loading Emme", nullable=True, metadata={"emme_extra": True})
    wait: Series[float] = Field(description="Emme node extra attribute; filled when loading Emme", nullable=True, metadata={"emme_extra": True})
    invt: Series[float] = Field(description="Emme node extra attribute; filled when loading Emme", nullable=True, metadata={"emme_extra": True})
    geometry: GeoSeries = Field(description="Node point geometry")

    class Config:
        coerce = True
        strict = False


class ModelTurns(TurnMovements):
    """Turn movements with Emme node ids (04)."""

    turn_id: Series[int] = Field(description="Turn id", nullable=False)
    i_node: Series[int] = Field(description="From node", nullable=False)
    j_node: Series[int] = Field(description="At node", nullable=False)
    k_node: Series[int] = Field(description="To node", nullable=False)


class TransitSegments(DataFrameModel):
    """One row per traced transit segment (14), once configured."""

    route_id: Series[int] = Field(description="Transit line (LineID)", nullable=False)
    INode: Series[int] = Field(description="Segment from node", nullable=False)
    JNode: Series[int] = Field(description="Segment to node", nullable=False)
    order: Series[int] = Field(description="Position along the route, from 1", nullable=False, ge=1)
    stop_number: Series[int] = Field(description="Stop count so far", nullable=False)
    is_stop: Series[int] = Field(description="1 if the segment ends at a stop", nullable=False, isin=[0, 1])
    i: Series[int] = Field(description="Link from node", nullable=False)
    j: Series[int] = Field(description="Link to node", nullable=False)
    length: Series[float] = Field(description="Link length in miles", nullable=False, ge=0)
    ttf: Series[int] = Field(description="Transit time function", nullable=False)
    stop_to_stop_distance: Series[float] = Field(description="Miles between stops", nullable=False, ge=0)
    loop_index: Series[int] = Field(description="Loop counter for routes that repeat nodes", nullable=False)
    seg_id: Series[str] = Field(description="Segment id", nullable=False)
    ij: Series[str] = Field(description='Link id, "i-j"', nullable=False)
    transit_mode: Series[str] = Field(description="Emme transit mode", nullable=False)
    LineID: Series[int] = Field(description="Transit line", nullable=False)

    class Config:
        coerce = True
        strict = False
