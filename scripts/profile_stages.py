"""Profile the DataFrames each pipeline stage produces.

Runs the full build for a config (outputs are written as usual) with a
pipeline hook that, after every stage, profiles each DataFrame the stage
produced. Everything goes to <output_dir>/logs/schema_profile/:

  <stage>__<attr>.csv       one row per column: dtype, null count, n_unique,
                            min/max for numeric columns (period stages are
                            named <stage>__<period>__<attr>)
  <stage>__diff.csv         columns added, removed or changed dtype, compared
                            with the stage's inputs (the input of the same
                            name, else the input closest in columns)
  drafts/<stage>__<attr>.py pa.infer_schema(df).to_script(): drafts to read,
                            not schemas to use
  00_inputs__<table>.*      the same for the NetworkData input tables
  summary.txt               added/removed columns per stage, and columns
                            that are entirely null or constant

Dicts of DataFrames (hov_tables) are profiled per key, as hov_tables.<key>.

Usage:
    python scripts/profile_stages.py -c configs/hotspur_2050_asim_frozen
"""

import argparse
import warnings
from pathlib import Path

import geopandas  # noqa: F401  (must load before the Emme modules)
import pandas as pd
import pandera.pandas as pa

from network_builder.cli.run import build_context
from network_builder.pipeline import Pipeline, default_pipeline


def expand(name, value):
    """(label, DataFrame) pairs for an attribute value."""
    if isinstance(value, pd.DataFrame):
        return [(name, value)]
    if isinstance(value, dict):
        return [
            (f"{name}.{key}", df)
            for key, df in value.items()
            if isinstance(df, pd.DataFrame)
        ]
    if name == "network_data" and value is not None:
        return [
            (f"network_data.{attr}", df)
            for attr, df in vars(value).items()
            if isinstance(df, pd.DataFrame)
        ]
    return []


def _nunique(series):
    try:
        if isinstance(series, geopandas.GeoSeries):
            return series.to_wkb().nunique(dropna=False)
        return series.nunique(dropna=False)
    except TypeError:  # unhashable values
        return series.astype(str).nunique(dropna=False)


def profile(df):
    rows = []
    for col in df.columns:
        s = df[col]
        if isinstance(s, pd.DataFrame):  # duplicate column name
            s = s.iloc[:, 0]
        numeric = pd.api.types.is_numeric_dtype(s) and not pd.api.types.is_bool_dtype(s)
        rows.append(
            {
                "column": col,
                "dtype": str(s.dtype),
                "rows": len(s),
                "null_count": int(s.isna().sum()),
                "n_unique": _nunique(s),
                "min": s.min() if numeric else None,
                "max": s.max() if numeric else None,
            }
        )
    return pd.DataFrame(rows)


def dtypes(df):
    return {str(c): str(t) for c, t in df.dtypes.items()}


def draft_script(df):
    if isinstance(df, geopandas.GeoDataFrame):
        df = pd.DataFrame(df.drop(columns=df.geometry.name))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return pa.infer_schema(df).to_script()


class ProfilingPipeline(Pipeline):
    def __init__(self, run_stages, period_stages, out_dir):
        super().__init__(run_stages, period_stages)
        self.out_dir = Path(out_dir)
        (self.out_dir / "drafts").mkdir(parents=True, exist_ok=True)
        self._inputs = {}
        self.summary = []

    # Snapshot input dtypes before the stage runs: stages overwrite the
    # attributes they produce (e.g. edges), so the hook alone cannot see them.
    def _run_stage(self, stage, ctx, period_state):
        self._inputs = {}
        for name in stage.requires:
            if name == "network_data":
                continue  # too broad; matched via the best overlap below
            value = self._get(stage, name, ctx, period_state)
            for label, df in expand(name, value):
                self._inputs[label] = dtypes(df)
        if any(n == "network_data" for n in stage.requires):
            for label, df in expand("network_data", ctx.network_data):
                self._inputs.setdefault(label, dtypes(df))
        super()._run_stage(stage, ctx, period_state)

    def profile_inputs(self, ctx):
        for label, df in expand("network_data", ctx.network_data):
            self._write("00_inputs", label.split(".", 1)[1], df)

    def on_stage_complete(self, stage, ctx, period_state):
        super().on_stage_complete(stage, ctx, period_state)
        prefix = stage.name
        if period_state is not None:
            prefix = f"{stage.name}__{period_state.time_period}"
        diffs = []
        for name in stage.produces:
            value = self._get(stage, name, ctx, period_state)
            for label, df in expand(name, value):
                self._write(prefix, label, df)
                diffs += self._diff(label, df)
        if diffs:
            pd.DataFrame(diffs).to_csv(self.out_dir / f"{prefix}__diff.csv", index=False)

    def _baseline(self, label, cols):
        if label in self._inputs:
            return label
        if not self._inputs:
            return None
        # Most shared columns; on a tie, fewest added plus removed (so
        # model_nodes is compared with tod_junctions, not tod_edges, which
        # carries the junction columns through the weave edges).
        return min(
            self._inputs,
            key=lambda k: (-len(cols & set(self._inputs[k])), len(cols ^ set(self._inputs[k]))),
        )

    def _diff(self, label, df):
        new = dtypes(df)
        base = self._baseline(label, set(new))
        old = self._inputs.get(base, {})
        rows = []
        for col, t in new.items():
            if col not in old:
                rows.append(dict(attr=label, baseline=base, column=col, change="added", old_dtype="", new_dtype=t))
            elif old[col] != t:
                rows.append(dict(attr=label, baseline=base, column=col, change="dtype", old_dtype=old[col], new_dtype=t))
        for col, t in old.items():
            if col not in new:
                rows.append(dict(attr=label, baseline=base, column=col, change="removed", old_dtype=t, new_dtype=""))
        return rows

    def _write(self, prefix, label, df):
        stats = profile(df)
        stats.to_csv(self.out_dir / f"{prefix}__{label}.csv", index=False)
        try:
            script = draft_script(df)
        except Exception as exc:  # drafts are a convenience
            script = f"# infer_schema failed: {exc!r}\n"
        (self.out_dir / "drafts" / f"{prefix}__{label}.py").write_text(script)
        n = len(df)
        all_null = stats.loc[(stats.null_count == n) & (n > 0), "column"].tolist()
        constant = stats.loc[
            (stats.n_unique == 1) & (stats.null_count < n), "column"
        ].tolist()
        self.summary.append((prefix, label, n, len(df.columns), all_null, constant))


def write_summary(pipeline):
    out = pipeline.out_dir
    lines = []
    for prefix, label, n, ncols, all_null, constant in pipeline.summary:
        lines.append(f"{prefix}  {label}: {n} rows, {ncols} columns")
        diff_file = out / f"{prefix}__diff.csv"
        if diff_file.exists():
            d = pd.read_csv(diff_file, keep_default_na=False)
            d = d[d.attr == label]
            if len(d):
                lines.append(f"    compared with: {d.baseline.iloc[0]}")
            for change in ("added", "removed", "dtype"):
                part = d[d.change == change]
                if change == "dtype":
                    items = [f"{r.column} ({r.old_dtype}->{r.new_dtype})" for r in part.itertuples()]
                else:
                    items = part.column.tolist()
                if items:
                    lines.append(f"    {change}: {', '.join(map(str, items))}")
        if all_null:
            lines.append(f"    all null: {', '.join(map(str, all_null))}")
        if constant:
            lines.append(f"    constant: {', '.join(map(str, constant))}")
    (out / "summary.txt").write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("-c", "--configs_dir", required=True)
    args = parser.parse_args()

    ctx = build_context(args.configs_dir)
    out_dir = Path(ctx.config.output_dir) / "logs" / "schema_profile"
    default = default_pipeline()
    pipeline = ProfilingPipeline(default.run_stages, default.period_stages, out_dir)
    pipeline.profile_inputs(ctx)
    pipeline.run(ctx)
    write_summary(pipeline)
    ctx.logger.info("Schema profile written to %s", out_dir)
    print(f"Schema profile written to {out_dir}")


if __name__ == "__main__":
    main()
