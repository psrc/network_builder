"""State shared between pipeline stages.

Data attributes hold only DataFrames/GeoDataFrames, dicts of them, or None.
The services (config, file_system, logger, network_data) and the Emme
project handle are the exceptions; each is marked below.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional


@dataclass
class PeriodState:
    """Tables built for one time period."""

    time_period: Optional[str] = None
    tod_edges: Any = None          # scenario edges + period HOV/weave edges
    tod_junctions: Any = None      # scenario junctions + period HOV junctions
    model_links: Any = None        # directed Emme links
    model_nodes: Any = None        # Emme nodes
    transit_segments: Any = None   # None when the period has no transit routes


@dataclass
class BuildContext:
    """Everything a build needs: services, run-level tables and per-period state."""

    # --- services (non-data) ---------------------------------------------
    config: Any = None
    tables_config: Any = None
    file_system: Any = None
    logger: Any = None
    network_data: Any = None   # NetworkData: the loaded input tables
    crs: Any = None            # output CRS (config.output_crs or input_crs)

    # --- run-level tables --------------------------------------------------
    edges: Any = None          # scenario edges (thinned; is_hov/is_managed after HOV)
    junctions: Any = None      # scenario junctions
    turns: Any = None          # turn movements with i/j/k node ids
    hov_tables: Optional[dict] = None  # edges, hov_edges, hov_junctions, hov_weave_edges
    bike_slope: Any = None     # i, j, upslp (from the first period's links)

    # --- tables built once, from the AM period ----------------------------
    taz_index: Any = None
    p_r_nodes: Any = None
    fare_zones: Any = None
    headways: Any = None
    transit_stops: Any = None

    # --- non-data: handle to the Emme project (EmmeProject) ------------------
    emme_project: Any = None

    # --- per-period state, keyed by time period ----------------------------
    periods: dict[str, PeriodState] = field(default_factory=dict)
