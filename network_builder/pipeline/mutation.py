"""Detect stages that change their input tables (config debug_mutation_check).

A fingerprint of a table is its row count, columns, dtypes, a hash of its
index and a hash per column (pd.util.hash_pandas_object; geometry as WKB).
The runner takes fingerprints of the tables in a stage's requires before
and after the stage runs, keeping the objects themselves, so a stage that
replaces an attribute with a new table is not reported; one that changes
the table it was given is.
"""

from __future__ import annotations

import hashlib

import numpy as np
import pandas as pd


def table_views(name, value):
    """{label: DataFrame} for a required attribute: a table, a dict of
    tables, or an object with tables() (NetworkData)."""
    if isinstance(value, pd.DataFrame):
        return {name: value}
    if isinstance(value, dict):
        return {f"{name}.{k}": v for k, v in value.items() if isinstance(v, pd.DataFrame)}
    tables = getattr(value, "tables", None)
    if callable(tables):
        return {f"{name}.{k}": v for k, v in tables().items() if isinstance(v, pd.DataFrame)}
    return {}


def _row_hashes(series) -> np.ndarray:
    """uint64 hash per row of series."""
    import geopandas as gpd

    if isinstance(series.dtype, gpd.array.GeometryDtype):
        series = gpd.GeoSeries(series).to_wkb()
    try:
        return pd.util.hash_pandas_object(series, index=False).to_numpy()
    except TypeError:  # unhashable values (lists, dicts): hash their repr
        return pd.util.hash_pandas_object(series.map(repr), index=False).to_numpy()


def fingerprint(df) -> dict:
    """Row count, columns, dtypes, index hash and per-column row hashes."""
    index = pd.util.hash_pandas_object(df.index.to_series(), index=False).to_numpy()
    columns = {}
    for i, column in enumerate(df.columns):
        columns[(i, column)] = _row_hashes(df.iloc[:, i])
    return {
        "rows": len(df),
        "columns": [str(c) for c in df.columns],
        "dtypes": [str(t) for t in df.dtypes],
        "index": hashlib.sha256(index.tobytes()).hexdigest(),
        "values": {str(c): h for (_, c), h in columns.items()},
        "attrs": {"crs": str(getattr(df, "crs", None)) if hasattr(df, "crs") else None},
    }


def describe_change(before, after) -> list[str]:
    """What changed between two fingerprints of the same table ([] if nothing)."""
    changes = []
    added = [c for c in after["columns"] if c not in before["columns"]]
    removed = [c for c in before["columns"] if c not in after["columns"]]
    if added:
        changes.append("columns added: " + ", ".join(added))
    if removed:
        changes.append("columns removed: " + ", ".join(removed))
    if before["rows"] != after["rows"]:
        changes.append(f"rows {before['rows']} -> {after['rows']}")
    elif before["index"] != after["index"]:
        changes.append("index changed")
    before_types = dict(zip(before["columns"], before["dtypes"]))
    after_types = dict(zip(after["columns"], after["dtypes"]))
    retyped = [
        f"{c} ({before_types[c]} -> {after_types[c]})"
        for c in after["columns"]
        if c in before_types and before_types[c] != after_types[c]
    ]
    if retyped:
        changes.append("dtypes changed: " + ", ".join(retyped))
    if before["rows"] == after["rows"]:
        changed = []
        for c in after["columns"]:
            if c in before["values"]:
                diff = int((before["values"][c] != after["values"][c]).sum())
                if diff:
                    changed.append(f"{c} ({diff} rows)")
        if changed:
            changes.append("values changed: " + ", ".join(changed))
    kept = [c for c in after["columns"] if c in before["columns"]]
    if not added and not removed and kept != before["columns"]:
        changes.append("columns reordered")
    if before["attrs"] != after["attrs"]:
        changes.append(f"crs {before['attrs']['crs']} -> {after['attrs']['crs']}")
    return changes
