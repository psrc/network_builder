"""Schemas for the tables built once, from the AM period (16-21)."""

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series
from pandera.typing.geopandas import GeoSeries


class TazIndex(DataFrameModel):
    """One row per zone node (taz_index)."""

    Zone_id: Series[int] = Field(description="Zone number (node i)", nullable=False, unique=True)
    zone_ordinal: Series[int] = Field(description="1..n", nullable=False, unique=True, ge=1)
    External: Series[float] = Field(description="External station flag (the zone node's Processing); null when the node has none", nullable=True)
    Capacity: Series[float] = Field(description="Park-and-ride stalls", nullable=False, ge=0)
    XCoord: Series[float] = Field(description="X coordinate", nullable=False)
    YCoord: Series[float] = Field(description="Y coordinate", nullable=False)
    Cost: Series[int] = Field(description="Parking cost", nullable=False)
    Dest_eligible: Series[int] = Field(description="1 if a valid destination", nullable=False, isin=[0, 1])
    geometry: GeoSeries = Field(description="Zone node geometry")

    class Config:
        coerce = True
        strict = False


class ParkRideNodes(DataFrameModel):
    """One row per park-and-ride zone node (p_r_nodes)."""

    ZoneID: Series[int] = Field(description="Zone number (node i)", nullable=False, unique=True)
    NodeID: Series[int] = Field(description="Zone ordinal of the lot", nullable=False)
    External: Series[float] = Field(description="External station flag (the zone node's Processing); null when the node has none", nullable=True)
    Capacity: Series[float] = Field(description="Stalls", nullable=False, ge=0)
    XCoord: Series[float] = Field(description="X coordinate", nullable=False)
    YCoord: Series[float] = Field(description="Y coordinate", nullable=False)
    Cost: Series[int] = Field(description="Parking cost", nullable=False)
    Dest_eligible: Series[int] = Field(description="1 if a valid destination", nullable=False, isin=[0, 1])
    geometry: GeoSeries = Field(description="Zone node geometry")

    class Config:
        coerce = True
        strict = False


class Headways(DataFrameModel):
    """One row per transit line: headway (minutes) per hour band."""

    LineID: Series[int] = Field(description="Transit line", nullable=False, unique=True)
    id: Series[int] = Field(description="Transit line (copy of LineID)", nullable=False)
    hdw_5to6: Series[float] = Field(nullable=False, ge=0)
    hdw_6to7: Series[float] = Field(nullable=False, ge=0)
    hdw_7to8: Series[float] = Field(nullable=False, ge=0)
    hdw_8to9: Series[float] = Field(nullable=False, ge=0)
    hdw_9to10: Series[float] = Field(nullable=False, ge=0)
    hdw_10to14: Series[float] = Field(nullable=False, ge=0)
    hdw_14to15: Series[float] = Field(nullable=False, ge=0)
    hdw_15to16: Series[float] = Field(nullable=False, ge=0)
    hdw_16to17: Series[float] = Field(nullable=False, ge=0)
    hdw_17to18: Series[float] = Field(nullable=False, ge=0)
    hdw_18to20: Series[float] = Field(nullable=False, ge=0)
    hdw_20to5: Series[float] = Field(nullable=False, ge=0)

    class Config:
        coerce = True
        strict = False


class TransitStops(DataFrameModel):
    """One row per stop junction, with a 0/1 flag per mode serving it."""

    PSRCJunctID: Series[int] = Field(description="Stop junction", nullable=False, unique=True)
    x: Series[float] = Field(description="X coordinate", nullable=False)
    y: Series[float] = Field(description="Y coordinate", nullable=False)
    bus: Series[int] = Field(nullable=False, isin=[0, 1])
    commuter_rail: Series[int] = Field(nullable=False, isin=[0, 1])
    light_rail: Series[int] = Field(nullable=False, isin=[0, 1])
    ferry: Series[int] = Field(nullable=False, isin=[0, 1])
    express: Series[int] = Field(nullable=False, isin=[0, 1])
    frequent: Series[int] = Field(nullable=False, isin=[0, 1])
    street_car: Series[int] = Field(nullable=False, isin=[0, 1])
    brt: Series[int] = Field(nullable=False, isin=[0, 1])

    class Config:
        coerce = True
        strict = False
