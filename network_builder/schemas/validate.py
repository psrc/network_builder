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


def trim_to_schema(model, df):
    """df without the columns model does not declare, in df's column order.

    Returns df itself when there is nothing to drop. The index is kept.
    """
    keep = set(model.to_schema().columns)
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


def validate_table(model, df, label, mode, logger=None, failures_dir=None):
    """Validate df against model (a DataFrameModel), lazily.

    The coerced frame that validate() returns is discarded: the build goes
    on with df as it was, so validation never changes outputs.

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
        model.validate(df, lazy=True)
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
    return None
