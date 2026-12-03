"""Validate a table against a schema without changing it."""

from __future__ import annotations

from pathlib import Path

import pandera.errors as pa_errors

MODES = ("off", "warn", "error")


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
        if failures_dir is not None:
            failures_dir = Path(failures_dir)
            failures_dir.mkdir(parents=True, exist_ok=True)
            failures.to_csv(failures_dir / f"{label}.csv", index=False)
        if mode == "error":
            raise
        return failures
    return None
