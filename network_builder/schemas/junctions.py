"""Junction schemas.

    Junctions -> ThinnedJunctions (+ScenarioNodeID) -> HOVJunctions
"""

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries


class Junctions(DataFrameModel):
    """Junction columns used by the build (the input junction table)."""

    PSRCjunctID: Series[int] = Field(description="PSRC junction ID", nullable=False, unique=True)
    JunctionType: Series[int] = Field(description="Junction type; 10 is always kept when thinning", nullable=False)
    EMME2nodeID: Series[float] = Field(description="Fixed Emme node id (zones, P&R lots); null otherwise", nullable=True)
    P_RStalls: Series[float] = Field(description="Park-and-ride stalls; null when not a lot", nullable=True)
    geometry: GeoSeries = Field(description="Junction point geometry")

    class Config:
        coerce = True
        strict = False


class ThinnedJunctions(Junctions):
    """Junctions at the ends of the thinned edges (03)."""

    ScenarioNodeID: Series[int] = Field(
        description="Emme node id: EMME2nodeID if > 0, else PSRCjunctID + node_offset",
        nullable=False,
        unique=True,
    )


class HOVJunctions(ThinnedJunctions):
    """Shifted copies of the junctions at the ends of HOV edges (hov_tables["hov_junctions"]).

    ScenarioNodeID is a new id, above those of the scenario junctions.
    """
