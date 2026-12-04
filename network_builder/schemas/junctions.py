"""Junction schemas.

    Junctions -> ThinnedJunctions (+ScenarioNodeID) -> HOVJunctions
"""

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries


class Junctions(DataFrameModel):
    """Junction columns used by the build (the input junction table)."""

    PSRCjunctID: Series[int] = Field(description="PSRC junction ID (shared by a GP junction and its HOV copy)", nullable=False)
    JunctionType: Series[int] = Field(description="Junction type; 10 is always kept when thinning", nullable=False)
    EMME2nodeID: Series[float] = Field(description="Fixed Emme node id (zones, P&R lots); null otherwise", nullable=True)
    P_RStalls: Series[float] = Field(description="Park-and-ride stalls; null when not a lot", nullable=True)
    Processing: Series[float] = Field(description="Processing code; external stations (written to Emme nodes); null when the junction has none", nullable=True)
    Modes: Series[str] = Field(description="Modes; becomes the modes of weave links", nullable=False)
    geometry: GeoSeries = Field(description="Junction point geometry")

    class Config:
        coerce = True
        strict = False


class ThinnedJunctions(Junctions):
    """Junctions at the ends of the thinned edges (03), and tod_junctions (11).

    tod_junctions adds the period's HOV junctions, which repeat their GP
    junction's PSRCjunctID: ScenarioNodeID is the unique key.
    """

    ScenarioNodeID: Series[int] = Field(
        description="Emme node id: EMME2nodeID if > 0, else PSRCjunctID + node_offset",
        nullable=False,
        unique=True,
    )


class HOVJunctions(ThinnedJunctions):
    """Shifted copies of the junctions at the ends of HOV edges (hov_tables["hov_junctions"]).

    ScenarioNodeID is a new id, above those of the scenario junctions.
    """
