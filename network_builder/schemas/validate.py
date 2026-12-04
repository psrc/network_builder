"""Validate a table against a schema without changing it."""

from __future__ import annotations

from pathlib import Path

import pandera.errors as pa_errors

MODES = ("off", "warn", "error")


class DataError(RuntimeError):
    """A value failed a check on a stop_on_failure column: the build stops."""


def columns_with(model, key):
    """Columns whose field metadata has a true value for key (e.g. "directional")."""
    return [
        name
        for name, column in model.to_schema().columns.items()
        if (column.metadata or {}).get(key)
    ]


def thin_compare_columns(model):
    """Columns two edges must agree on to be merged when thinning (field
    metadata thin_compare), optional ones included."""
    return columns_with(model, "thin_compare")


def swap_direction(column):
    """The other direction's name of a directional column: IJx <-> JIx."""
    if column[:2] not in ("IJ", "JI"):
        raise ValueError(f"{column!r} is not an IJ/JI column")
    return column[1] + column[0] + column[2:]


def directional_pairs(model):
    """{column: other direction's column} for every directional column
    (field metadata directional), both ways: {"IJLanesGPAM": "JILanesGPAM",
    "JILanesGPAM": "IJLanesGPAM", ...}. Raises ValueError when a
    directional column has no partner in the schema."""
    columns = columns_with(model, "directional")
    pairs = {column: swap_direction(column) for column in columns}
    unpaired = sorted(c for c, other in pairs.items() if other not in pairs)
    if unpaired:
        raise ValueError(f"{model.__name__}: directional columns without a partner: {unpaired}")
    return pairs


# Config settings that name columns the build keeps or reads; trimming
# keeps them even when no schema declares them. (Edge columns a region has
# and others do not belong in its edge_columns.yaml.)
CONFIG_COLUMN_LISTS = (
    "intermediate_keep_columns",
    "additional_keep_columns",
    "toll_columns",
    "project_columns",
    "project_update_columns",
    "emme_link_columns",
    "emme_node_columns",
    "extra_attributes",  # {"LINK": [...], "NODE": [...], ...}
)


def _extra_attributes(config, kind):
    extra = getattr(config, "extra_attributes", None) or {}
    return set(c for c in extra.get(kind, []) if c) if isinstance(extra, dict) else set()


def _config_lists(config, settings):
    names = set()
    for setting in settings:
        value = getattr(config, setting, None) or []
        lists = value.values() if isinstance(value, dict) else [value]
        for columns in lists:
            names.update(c for c in columns if c)
    return names


def config_columns(config, model=None):
    """Column names the config's column settings name for model's table.

    Most lists name edge and link columns; emme_node_columns and the
    extra_attributes keys name columns of other tables. Each table keeps
    only the names meant for it:
      - junctions and nodes: emme_node_columns + extra_attributes["NODE"]
      - transit lines: extra_attributes["TRANSIT_LINE"]
      - turns and transit points: none
      - project routes: project_columns + project_update_columns (what
        core/projects.py reads from them; the directional attributes are
        declared by the config's ProjectRoutes schema)
      - every other table (edges, links, ...): the edge lists (not the
        project lists, which name project-route columns) +
        extra_attributes["LINK"]
    With model None, every name in every list.
    """
    if model is None:
        return _config_lists(config, CONFIG_COLUMN_LISTS)
    from network_builder.schemas.inputs import (
        ProjectRouteColumns,
        TransitLines,
        TransitPoints,
        TurnMovements,
    )
    from network_builder.schemas.junctions import Junctions
    from network_builder.schemas.links import ModelNodes

    if issubclass(model, (TurnMovements, TransitPoints)):
        return set()
    if issubclass(model, TransitLines):
        return _extra_attributes(config, "TRANSIT_LINE")
    if issubclass(model, (Junctions, ModelNodes)):
        return _config_lists(config, ["emme_node_columns"]) | _extra_attributes(config, "NODE")
    if issubclass(model, ProjectRouteColumns):
        return _config_lists(config, ["project_columns", "project_update_columns"])
    not_edge = ("emme_node_columns", "extra_attributes", "project_columns", "project_update_columns")
    edge_lists = [s for s in CONFIG_COLUMN_LISTS if s not in not_edge]
    return _config_lists(config, edge_lists) | _extra_attributes(config, "LINK")


def trim_to_schema(model, df, keep_also=()):
    """df without the columns model does not declare, in df's column order.

    Columns in keep_also (usually config_columns(config, model)) are kept too.
    Returns df itself when there is nothing to drop. The index is kept.
    """
    keep = set(model.to_schema().columns) | set(keep_also)
    columns = [c for c in df.columns if c in keep]
    if len(columns) == len(df.columns):
        return df
    return df[columns]


def _report_stops(model, df, failures, label, logger):
    """Log each failure on a stop_on_failure column; return how many."""
    stop_columns = columns_with(model, "stop_on_failure")
    stops = failures[
        failures["column"].isin(stop_columns)
        & (failures["check"] != "column_in_dataframe")
    ]
    if stops.empty or logger is None:
        return len(stops)
    keys = [k for k in columns_with(model, "key") if k in df.columns]
    key = keys[0] if keys else None
    for row in stops.itertuples():
        where = f"row {row.index}"
        if key is not None and row.index in df.index:
            value = df.loc[row.index, key]
            if hasattr(value, "iloc"):  # duplicate index labels
                value = value.iloc[0]
            where = f"{key} {value:g}" if isinstance(value, float) else f"{key} {value}"
        logger.error(
            "Data error in %s: %s: %s = %s fails %s",
            label, where, row.column, row.failure_case, row.check,
        )
    return len(stops)


def validate_table(model, df, label, mode, logger=None, failures_dir=None, result=None):
    """Validate df against model (a DataFrameModel), lazily.

    When df is valid and result (a dict) is given, result["validated"] is
    the frame validate() returns, with the schema's dtypes coerced; the
    runner passes that on to the next stage. df itself is never changed.

    mode:
      "off"   - do nothing.
      "warn"  - log one line per failing check (label, column, check, number
                of failures), write the failure cases to
                <failures_dir>/<label>.csv, and continue.
      "error" - the same, then raise the SchemaErrors.

    In "warn" and "error", a failure on a column whose field metadata has
    stop_on_failure (e.g. lane counts) is logged as an error, naming the
    row by its key column (metadata "key", e.g. PSRCEdgeID), and raises
    DataError: those are data errors the build must not run on.

    Returns the failure cases DataFrame, or None when df is valid (or mode
    is "off").
    """
    if mode not in MODES:
        raise ValueError(f"schema_validation must be one of {MODES}, not {mode!r}")
    if mode == "off":
        return None
    try:
        validated = model.validate(df, lazy=True)
    except pa_errors.SchemaErrors as exc:
        failures = exc.failure_cases
        if logger is not None:
            missing = failures["check"] == "column_in_dataframe"
            if missing.any():
                names = failures.loc[missing, "failure_case"].astype(str).tolist()
                logger.warning(
                    "Schema %s (%s): %s missing column(s): %s",
                    label, model.__name__, len(names), ", ".join(names),
                )
            counts = (
                failures[~missing]
                .fillna({"column": "<frame>"})
                .groupby(["column", "check"], dropna=False, sort=False)
                .size()
            )
            for (column, check), n in counts.items():
                logger.warning(
                    "Schema %s (%s): %s %s failed for %s row(s)",
                    label, model.__name__, column, check, n,
                )
        failures_file = None
        if failures_dir is not None:
            failures_dir = Path(failures_dir)
            failures_dir.mkdir(parents=True, exist_ok=True)
            failures_file = failures_dir / f"{label}.csv"
            failures.to_csv(failures_file, index=False)
        n_stops = _report_stops(model, df, failures, label, logger)
        if n_stops:
            raise DataError(
                f"{label}: {n_stops} value(s) fail checks that stop the build "
                f"(see the log{' and ' + str(failures_file) if failures_file else ''})"
            ) from exc
        if mode == "error":
            raise
        return failures
    if result is not None:
        result["validated"] = validated
    return None
