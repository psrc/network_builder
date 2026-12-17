"""This implementation's schemas (config.yaml schema_file); the package's
are used for every table not declared here. See
network_builder/schemas/custom.py.

The edges have the package's columns plus Processing_x: the edges'
Processing when the mode_attributes table, with its own Processing, is
merged in. The links keep Processing_x in Processing's place.
"""

from typing import Optional

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries

import network_builder.schemas as base


class Edges(base.Edges):
    Processing: Optional[Series[int]] = Field(description="Processing code; these edges have Processing_x instead", nullable=False, metadata={"directional": False, "thin_compare": True})
    Processing_x: Optional[Series[int]] = Field(
        description="Processing code of the edge, when mode_attributes also has one",
        nullable=False,
        metadata={"thin_compare": True},
    )


# The stages after Edges, declared again so that they inherit this Edges.
class ScenarioEdges(Edges, base.ScenarioEdges):
    pass


class ThinnedEdges(ScenarioEdges, base.ThinnedEdges):
    pass


class HOVFlaggedEdges(ThinnedEdges, base.HOVFlaggedEdges):
    pass


class HOVEdges(HOVFlaggedEdges, base.HOVEdges):
    pass


class TransRefEdges(Edges, base.TransRefEdges):
    pass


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
    PSRCEdgeID: Series[float] = Field(description="Source edge; null on weave links", nullable=True, metadata={"emme_extra": True})
    FacilityType: Series[int] = Field(description="Facility type", nullable=False, metadata={"emme_extra": True})
    Processing_x: Series[float] = Field(description="Processing code of the edge (Processing_x); on weave links the GP junction's, null when it has none", nullable=True)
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


class TransitLines(base.TransitLines):
    """frequent is not an Emme extra attribute here."""

    frequent: Series[int] = Field(description="Frequent-service flag", nullable=False, isin=[0, 1])
