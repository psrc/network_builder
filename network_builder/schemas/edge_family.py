"""The edge schemas of a config: built from its time periods and its region's
extra columns.

    make_edge_schemas(time_periods, extra_columns) -> EdgeSchemas

builds, from EdgeColumns (the columns every region has):

    Edges            EdgeColumns + per-period lanes and tolls + extra columns
    ScenarioEdges, ThinnedEdges, HOVFlaggedEdges, HOVEdges
                     each the one before it + the columns its stage adds
    TransRefEdges    Edges + the input-only columns
    ProjectRoutes    ProjectRouteColumns + the new value of every
                     directional, non-toll edge column

Per period and direction (IJ, JI): LanesGP, LanesHOV (lane counts: >= 0,
stop the build when negative) and the six tolls (SOV, HOV2, HOV3, TrkLt,
TrkMed, TrkHvy).

A region's extra columns are the edge columns not every region has (bike
types or bike facilities, Channelization, Processing_x, ...). They come
from edge_columns.yaml in the configs folder (config.edge_columns_file):

    IJBikeType: {dtype: int, directional: true, thin_compare: true}
    Channelization: {dtype: float, ge: 0, thin_compare: true, required: false}

Keys: dtype (int, float or str; required), description, nullable (default
false), required (default true; false = checked only when present), ge,
le, isin, and the metadata flags directional, thin_compare, toll,
stop_on_failure (default false).

edge_schemas_for(config) is the config's family; for_config(model, config)
swaps a default class (the module-level Edges, ScenarioEdges, ...) for the
config's class of the same name. The pipeline validates and trims with
for_config, so a stage can declare the default classes.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Optional

from pandera.pandas import Field
from pandera.typing import Series

from network_builder.schemas.edges import (
    EdgeColumns,
    hov_edge_fields,
    hov_flagged_edge_fields,
    scenario_edge_fields,
    thinned_edge_fields,
)
from network_builder.schemas.inputs import ProjectRouteColumns, project_attr, trans_ref_edge_fields

DEFAULT_TIME_PERIODS = ("AM", "MD", "PM", "EV", "NI")
DIRECTIONS = ("IJ", "JI")
# (column part, description part)
LANE_CLASSES = (("GP", "GP"), ("HOV", "HOV"))
TOLL_CLASSES = (
    ("SOV", "SOV"),
    ("HOV2", "HOV2"),
    ("HOV3", "HOV3"),
    ("TrkLt", "truck light"),
    ("TrkMed", "truck medium"),
    ("TrkHvy", "truck heavy"),
)
DTYPES = {"int": int, "float": float, "str": str}
FLAGS = ("directional", "thin_compare", "toll", "stop_on_failure")
SPEC_KEYS = {"dtype", "description", "nullable", "required", "ge", "le", "isin", *FLAGS}
NAMES = ("Edges", "ScenarioEdges", "ThinnedEdges", "HOVFlaggedEdges", "HOVEdges", "TransRefEdges", "ProjectRoutes")


@dataclass(frozen=True)
class EdgeSchemas:
    """One config's edge schema classes."""

    time_periods: tuple
    Edges: type
    ScenarioEdges: type
    ThinnedEdges: type
    HOVFlaggedEdges: type
    HOVEdges: type
    TransRefEdges: type
    ProjectRoutes: type

    def by_name(self, name):
        return getattr(self, name) if name in NAMES else None


def _metadata(**flags):
    """Field metadata: directional and thin_compare always present, the
    other flags only when set (as in the hand-written schemas)."""
    metadata = {"directional": bool(flags.get("directional")), "thin_compare": bool(flags.get("thin_compare"))}
    metadata.update({k: True for k in ("toll", "stop_on_failure") if flags.get(k)})
    return metadata


def period_fields(time_periods):
    """{column: (annotation, Field)} for the per-period lanes and tolls."""
    fields = {}
    for part, label in LANE_CLASSES:
        for direction in DIRECTIONS:
            for period in time_periods:
                fields[f"{direction}Lanes{part}{period}"] = (
                    Series[float],
                    Field(
                        description=f"{direction} {label} lanes - {period}",
                        metadata=_metadata(directional=True, thin_compare=True, stop_on_failure=True),
                        nullable=False,
                        ge=0,
                    ),
                )
    for part, label in TOLL_CLASSES:
        for direction in DIRECTIONS:
            for period in time_periods:
                fields[f"{direction}toll{part}{period}"] = (
                    Series[float],
                    Field(
                        description=f"{direction} toll {label} - {period}",
                        metadata=_metadata(directional=True, thin_compare=True, toll=True),
                        nullable=False,
                    ),
                )
    return fields


def check_extra_columns(extra_columns, source="edge_columns"):
    """extra_columns ({column: spec}) checked; raises ValueError naming source."""
    if not isinstance(extra_columns, dict):
        raise ValueError(f"{source}: expected a mapping of column name to settings")
    for column, spec in extra_columns.items():
        if not isinstance(spec, dict):
            raise ValueError(f"{source}: {column}: expected a mapping of settings")
        unknown = set(spec) - SPEC_KEYS
        if unknown:
            raise ValueError(f"{source}: {column}: unknown setting(s) {sorted(unknown)}; allowed: {sorted(SPEC_KEYS)}")
        if spec.get("dtype") not in DTYPES:
            raise ValueError(f"{source}: {column}: dtype must be one of {sorted(DTYPES)}")
    return extra_columns


def _extra_field(spec):
    series = Series[DTYPES[spec["dtype"]]]
    annotation = series if spec.get("required", True) else Optional[series]
    checks = {k: (list(spec[k]) if k == "isin" else spec[k]) for k in ("ge", "le", "isin") if k in spec}
    field = Field(
        description=spec.get("description"),
        metadata=_metadata(**{k: spec.get(k) for k in FLAGS}),
        nullable=bool(spec.get("nullable", False)),
        **checks,
    )
    return annotation, field


def _model(name, base, fields, doc):
    namespace = {"__annotations__": {}, "__doc__": doc, "__module__": __name__}
    for column, (annotation, field) in fields.items():
        namespace["__annotations__"][column] = annotation
        namespace[column] = field
    return type(name, (base,), namespace)


def _freeze(extra_columns):
    """A hashable copy of extra_columns (for the cache)."""
    def value(v):
        return tuple(v) if isinstance(v, list) else v

    return tuple(
        (column, tuple(sorted((k, value(v)) for k, v in spec.items())))
        for column, spec in (extra_columns or {}).items()
    )


def make_edge_schemas(time_periods=DEFAULT_TIME_PERIODS, extra_columns=None):
    """The edge schema classes for time_periods and a region's extra columns
    ({column: spec}, see the module docstring). Cached: the same arguments
    give the same classes."""
    check_extra_columns(extra_columns or {})
    return _make(tuple(time_periods), _freeze(extra_columns))


@lru_cache(maxsize=None)
def _make(time_periods, frozen_extra):
    extra_columns = {column: dict(spec) for column, spec in frozen_extra}
    shared = set(EdgeColumns.to_schema().columns)
    fields = period_fields(time_periods)
    clash = sorted((shared | set(fields)) & set(extra_columns))
    if clash:
        raise ValueError(f"edge_columns: {clash} are already edge columns; remove them from the region's file")
    fields.update({column: _extra_field(spec) for column, spec in extra_columns.items()})

    periods = ", ".join(time_periods)
    edges = _model(
        "Edges", EdgeColumns, fields,
        f"Edge columns used by the build, for {periods}, with the region's extra columns.",
    )
    scenario = _model("ScenarioEdges", edges, scenario_edge_fields(), scenario_edge_fields.__doc__)
    thinned = _model("ThinnedEdges", scenario, thinned_edge_fields(), thinned_edge_fields.__doc__)
    flagged = _model("HOVFlaggedEdges", thinned, hov_flagged_edge_fields(), hov_flagged_edge_fields.__doc__)
    hov = _model("HOVEdges", flagged, hov_edge_fields(), hov_edge_fields.__doc__)
    trans_ref = _model("TransRefEdges", edges, trans_ref_edge_fields(), trans_ref_edge_fields.__doc__)

    # A project sets the new value of every directional, non-toll column.
    project_fields = {}
    for column, spec in edges.to_schema().columns.items():
        metadata = spec.metadata or {}
        if metadata.get("directional") and not metadata.get("toll"):
            series = Series[float] if spec.required else Optional[Series[float]]
            project_fields[column] = (series, project_attr(directional=True))
    project_routes = _model("ProjectRoutes", ProjectRouteColumns, project_fields, ProjectRouteColumns.__doc__)

    return EdgeSchemas(time_periods, edges, scenario, thinned, flagged, hov, trans_ref, project_routes)


def read_edge_columns(path):
    """The region's extra columns from a YAML file ({} for None)."""
    if not path:
        return {}
    import yaml

    with open(path) as f:
        extra = yaml.safe_load(f) or {}
    return check_extra_columns(extra, source=str(path))


DEFAULT = make_edge_schemas()


def edge_schemas_for(config) -> EdgeSchemas:
    """The edge schemas of config: its time_periods (default AM, MD, PM, EV,
    NI) and the extra columns in its edge_columns_file (default none)."""
    if config is None:
        return DEFAULT
    periods = getattr(config, "time_periods", None) or DEFAULT_TIME_PERIODS
    path = getattr(config, "edge_columns_file", None)
    return make_edge_schemas(periods, read_edge_columns(path))


def for_config(model, config):
    """config's class for model when model is one of the default edge
    classes (DEFAULT); model itself otherwise."""
    if model is None or config is None:
        return model
    name = getattr(model, "__name__", None)
    if DEFAULT.by_name(name) is not model:
        return model
    return edge_schemas_for(config).by_name(name)


def default_path(configs_dir) -> Path:
    return Path(configs_dir) / "edge_columns.yaml"
