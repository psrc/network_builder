"""Compare a network_builder output directory against a reference ("truth") run.

Covers, for every file found in the truth directory:
  * shapefiles/<P>/<P>_edges.shp, <P>_junctions.shp   (attributes + geometry)
  * shapefiles/<P>/<P>_transit_segments.csv
  * build_files/TAZIndex.txt, p_r_nodes.csv, headways.csv, transit_stops.csv
  * build_files/transit_fare_zones.grt                 (Emme transaction)
  * build_files/{roadway,shape,transit,turns}/*.in     (Emme transactions)
  * build_files/extra_attributes/*/*.txt                (Emme extra attribute exports)

Rows are matched on per-file key columns (falling back to all columns when a
key is unavailable), so ordering differences never count as differences.
Numeric values are compared with a tolerance; Emme ``c`` comment lines (which
carry run timestamps) are ignored.

Usage:
    python scripts/compare_outputs.py D:/workspace/networks/asim_2050
    python scripts/compare_outputs.py OUT --truth D:/workspace/networks/asim_2050_truth \
        --rtol 1e-6 --atol 1e-6 --samples 5 --only "*edges*" --report diff.txt

Exit code: 0 if everything passes, 1 otherwise.
"""

from __future__ import annotations

import argparse
import fnmatch
import re
import shlex
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

DEFAULT_TRUTH = Path(r"D:\workspace\networks\asim_2050_truth")

# (glob relative to output root, key columns) -- first match wins.
TABULAR_SPECS: list[tuple[str, list[str]]] = [
    ("shapefiles/*/*_edges.shp", ["i", "j"]),
    ("shapefiles/*/*_junctions.shp", ["i"]),
    ("shapefiles/*/*_transit_segments.csv", ["route_id", "order"]),
    ("build_files/TAZIndex.txt", ["Zone_id"]),
    ("build_files/p_r_nodes.csv", ["NodeID"]),
    ("build_files/headways.csv", ["LineID"]),
    ("build_files/transit_stops.csv", ["PSRCJunctID"]),
    ("build_files/extra_attributes/*/extra_links_*.txt", ["inode", "jnode"]),
    ("build_files/extra_attributes/*/extra_nodes_*.txt", ["inode"]),
    ("build_files/extra_attributes/*/extra_transit_lines_*.txt", ["line"]),
]

TRANSACTION_GLOBS = [
    "build_files/transit_fare_zones.grt",
    "build_files/roadway/*.in",
    "build_files/shape/*.in",
    "build_files/transit/*.in",
    "build_files/turns/*.in",
]

pd.set_option("display.width", 250)
pd.set_option("display.max_columns", 30)
pd.set_option("display.max_colwidth", 60)


# --------------------------------------------------------------------------- #
# Results
# --------------------------------------------------------------------------- #
@dataclass
class Result:
    path: str
    status: str = "PASS"  # PASS | WARN | FAIL | MISSING | ERROR
    summary: list[str] = field(default_factory=list)
    details: list[str] = field(default_factory=list)

    def fail(self, summary: str, detail: str | None = None) -> None:
        self.status = "FAIL"
        self.summary.append(summary)
        if detail:
            self.details.append(detail)

    def warn(self, summary: str) -> None:
        if self.status == "PASS":
            self.status = "WARN"
        self.summary.append(summary)


@dataclass
class Options:
    rtol: float
    atol: float
    geom_tol: float
    samples: int
    max_cols: int
    keep_index_cols: bool


# --------------------------------------------------------------------------- #
# Tabular files
# --------------------------------------------------------------------------- #
def read_table(path: Path) -> pd.DataFrame:
    suffix = path.suffix.lower()
    if suffix == ".shp":
        import pyogrio

        return pyogrio.read_dataframe(path)
    if suffix == ".csv":
        return pd.read_csv(path, low_memory=False)
    if path.name == "TAZIndex.txt":
        return pd.read_csv(path, sep="\t")
    # Emme extra-attribute exports: whitespace delimited with a header row.
    return pd.read_csv(path, sep=r"\s+")


def _as_numeric(s: pd.Series) -> pd.Series | None:
    """Return s as float if every non-null value converts cleanly, else None."""
    if pd.api.types.is_bool_dtype(s):
        return s.astype(float)
    if pd.api.types.is_numeric_dtype(s):
        return s.astype(float)
    conv = pd.to_numeric(s, errors="coerce")
    if (conv.notna() == s.notna()).all():
        return conv.astype(float)
    return None


def _norm_str(s: pd.Series) -> pd.Series:
    return s.astype(object).where(s.notna(), "<NA>").astype(str).str.strip()


def _prepare(df: pd.DataFrame, opts: Options) -> tuple[pd.DataFrame, list[str]]:
    dropped = []
    if not opts.keep_index_cols:
        dropped = [c for c in df.columns if str(c).startswith("Unnamed: ")]
        df = df.drop(columns=dropped)
    return df, dropped


def _sort_key_frame(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Sort by cols using stable string/numeric representations."""
    tmp = pd.DataFrame(index=df.index)
    for c in cols:
        num = _as_numeric(df[c])
        tmp[c] = num if num is not None else _norm_str(df[c])
    order = tmp.sort_values(cols, kind="mergesort", na_position="last").index
    return df.loc[order].reset_index(drop=True)


def _add_occurrence(df: pd.DataFrame, keys: list[str], value_cols: list[str]) -> pd.DataFrame:
    """Disambiguate duplicate keys with an occurrence counter (after a full sort)."""
    df = _sort_key_frame(df, keys + [c for c in value_cols if c not in keys])
    df["_occ"] = df.groupby(keys, sort=False, dropna=False).cumcount()
    return df


def compare_tables(rel: str, truth_path: Path, test_path: Path, keys: list[str], opts: Options) -> Result:
    res = Result(rel)
    a, dropped_a = _prepare(read_table(truth_path), opts)
    b, dropped_b = _prepare(read_table(test_path), opts)
    if dropped_a or dropped_b:
        res.summary.append(f"ignored index column(s) {sorted(set(dropped_a) | set(dropped_b))}")

    geom_col = "geometry" if "geometry" in a.columns and "geometry" in b.columns else None
    cols_a, cols_b = list(a.columns), list(b.columns)
    only_a = [c for c in cols_a if c not in cols_b]
    only_b = [c for c in cols_b if c not in cols_a]
    if only_a:
        res.fail(f"columns only in truth: {only_a}")
    if only_b:
        res.fail(f"columns only in test: {only_b}")
    if cols_a != cols_b and not only_a and not only_b:
        res.warn("column order differs")
    common = [c for c in cols_a if c in cols_b]
    value_cols = [c for c in common if c != geom_col]

    if len(a) != len(b):
        res.fail(f"row count truth={len(a)} test={len(b)}")
    else:
        res.summary.insert(0, f"{len(a)} rows")

    for c in value_cols:
        if str(a[c].dtype) != str(b[c].dtype):
            res.warn(f"dtype {c}: truth={a[c].dtype} test={b[c].dtype}")

    use_keys = [k for k in keys if k in value_cols]
    if use_keys != keys:
        res.warn(f"key columns {keys} unavailable; matching on all columns")
        use_keys = value_cols

    # Make key columns comparable across dtype drift (e.g. int vs float ids).
    for k in use_keys:
        na, nb = _as_numeric(a[k]), _as_numeric(b[k])
        if na is not None and nb is not None:
            integral = all(((s.dropna() % 1) == 0).all() for s in (na, nb))
            a[k], b[k] = (na.astype("Int64"), nb.astype("Int64")) if integral else (na, nb)
        else:
            a[k], b[k] = _norm_str(a[k]), _norm_str(b[k])

    a = _add_occurrence(a, use_keys, value_cols)
    b = _add_occurrence(b, use_keys, value_cols)
    mkeys = use_keys + ["_occ"]
    dup_a = int((a["_occ"] > 0).sum())
    if dup_a:
        res.summary.append(f"{dup_a} duplicate key rows in truth (matched by occurrence)")

    merged = a.merge(b, on=mkeys, how="outer", suffixes=("__truth", "__test"), indicator=True)
    left = merged[merged["_merge"] == "left_only"]
    right = merged[merged["_merge"] == "right_only"]
    both = merged[merged["_merge"] == "both"].reset_index(drop=True)

    def _side_sample(frame: pd.DataFrame, suffix: str) -> str:
        cols = use_keys + [f"{c}{suffix}" for c in value_cols if c not in use_keys][:8]
        out = frame[cols].head(opts.samples).copy()
        out.columns = [c.replace(suffix, "") for c in out.columns]
        return out.to_string(index=False)

    if len(left):
        res.fail(f"{len(left)} rows only in truth", f"rows only in truth (keys {use_keys}):\n{_side_sample(left, '__truth')}")
    if len(right):
        res.fail(f"{len(right)} rows only in test", f"rows only in test (keys {use_keys}):\n{_side_sample(right, '__test')}")

    # Column-by-column comparison on matched rows.
    col_diffs: list[tuple[str, int, pd.DataFrame]] = []
    for c in value_cols:
        if c in use_keys:
            continue
        ta, tb = both[f"{c}__truth"], both[f"{c}__test"]
        na, nb = _as_numeric(ta), _as_numeric(tb)
        if na is not None and nb is not None:
            eq = np.isclose(na.to_numpy(), nb.to_numpy(), rtol=opts.rtol, atol=opts.atol, equal_nan=True)
            diff = pd.Series(np.abs(na.to_numpy() - nb.to_numpy()))
        else:
            eq = (_norm_str(ta) == _norm_str(tb)).to_numpy()
            diff = None
        bad = ~eq
        if bad.any():
            sample = both.loc[bad, use_keys].head(opts.samples).copy()
            sample["truth"] = ta[bad].head(opts.samples).to_numpy()
            sample["test"] = tb[bad].head(opts.samples).to_numpy()
            if diff is not None:
                sample["abs_diff"] = diff[bad].head(opts.samples).to_numpy()
            col_diffs.append((c, int(bad.sum()), sample))

    if geom_col:
        import shapely

        ga = both[f"{geom_col}__truth"].to_numpy()
        gb = both[f"{geom_col}__test"].to_numpy()
        both_null = pd.isna(ga) & pd.isna(gb)
        any_null = pd.isna(ga) | pd.isna(gb)
        eq = np.zeros(len(both), dtype=bool)
        ok = ~any_null
        eq[ok] = shapely.equals_exact(ga[ok], gb[ok], tolerance=opts.geom_tol)
        eq |= both_null
        bad = ~eq
        if bad.any():
            sample = both.loc[bad, use_keys].head(opts.samples).copy()
            sample["truth"] = [g.wkt[:60] if g is not None else None for g in ga[bad][: opts.samples]]
            sample["test"] = [g.wkt[:60] if g is not None else None for g in gb[bad][: opts.samples]]
            col_diffs.append((geom_col, int(bad.sum()), sample))

    if col_diffs:
        col_diffs.sort(key=lambda t: -t[1])
        listing = ", ".join(f"{c}({n})" for c, n, _ in col_diffs)
        res.fail(f"{len(col_diffs)} column(s) differ on matched rows: {listing}")
        for c, n, sample in col_diffs[: opts.max_cols]:
            res.details.append(f"column '{c}': {n} of {len(both)} matched rows differ\n{sample.to_string(index=False)}")
        if len(col_diffs) > opts.max_cols:
            res.details.append(f"... {len(col_diffs) - opts.max_cols} more differing columns not shown")

    if truth_path.suffix.lower() == ".shp":
        prj_a, prj_b = truth_path.with_suffix(".prj"), test_path.with_suffix(".prj")
        if prj_a.exists() and (not prj_b.exists() or prj_a.read_text().strip() != prj_b.read_text().strip()):
            res.fail(".prj (CRS) differs or missing")
    return res


# --------------------------------------------------------------------------- #
# Emme transaction files (.in / .grt)
# --------------------------------------------------------------------------- #
_ACTION_RE = re.compile(r"^(a\*|a|r|d|m)(?=[\s'])\s*(.*)$")
_NUM_RE = re.compile(r"^(.*?)([+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)$")

# section name -> indices (into the post-action tokens) that form the record key
SECTION_KEYS = {
    "nodes": [0],
    "links": [0, 1],
    "turns": [0, 1, 2],
    "linkvertices": None,  # handled specially: 'a i j n x y' / 'r i j'
    "groups": [1],  # 'a gt2: 17' -> key by zone
    "lines": [0],
}


def _split(rest: str) -> list[str]:
    if "'" not in rest and '"' not in rest:
        return rest.split()  # fast path; shlex is ~50x slower
    try:
        return shlex.split(rest, posix=False)
    except ValueError:
        return rest.split()


def parse_transaction(path: Path) -> tuple[dict[tuple, list[str]], Counter]:
    """Parse an Emme transaction file into {key: tokens}. Comments are skipped."""
    records: dict[tuple, list[str]] = {}
    occ: Counter = Counter()
    section = "?"
    current_line_key: tuple | None = None
    with path.open("r", errors="replace") as fh:
        for raw in fh:
            line = raw.rstrip("\r\n")
            stripped = line.strip()
            if not stripped or stripped.startswith("c ") or stripped == "c":
                continue
            if stripped.startswith("t "):
                section = stripped[2:].split()[0]
                current_line_key = None
                continue
            m = _ACTION_RE.match(stripped)
            if m and not line[:1].isspace():
                action, rest = m.group(1), m.group(2)
                toks = _split(rest)
                if section == "linkvertices":
                    idx = [0, 1] if action == "r" else [0, 1, 2]
                else:
                    idx = SECTION_KEYS.get(section)
                if idx is None or max(idx, default=-1) >= len(toks):
                    key_parts = tuple(toks)
                else:
                    key_parts = tuple(toks[i] for i in idx)
                base = (section, action if section == "linkvertices" else "", *key_parts)
                n = occ[base]
                occ[base] += 1
                key = base + (n,)
                records[key] = [action] + toks
                current_line_key = key if section == "lines" else None
            elif current_line_key is not None:
                # transit itinerary continuation line
                records[current_line_key].append("|")
                records[current_line_key].extend(_split(stripped))
            else:
                base = (section, "raw", stripped)
                n = occ[base]
                occ[base] += 1
                records[base + (n,)] = [stripped]
    return records, occ


def _tok_equal(x: str, y: str, opts: Options) -> bool:
    if x == y:
        return True
    mx, my = _NUM_RE.match(x), _NUM_RE.match(y)
    if not (mx and my) or mx.group(1) != my.group(1):
        return False
    return bool(np.isclose(float(mx.group(2)), float(my.group(2)), rtol=opts.rtol, atol=opts.atol))


def _tokens_equal(a: list[str], b: list[str], opts: Options) -> tuple[bool, int]:
    for i, (x, y) in enumerate(zip(a, b)):
        if not _tok_equal(x, y, opts):
            return False, i
    if len(a) != len(b):
        return False, min(len(a), len(b))
    return True, -1


def _fmt_key(key: tuple) -> str:
    section, action, *rest = key
    occ = rest.pop()
    s = f"[{section}{' ' + action if action else ''}] {' '.join(map(str, rest))}"
    return s + (f" (#{occ + 1})" if occ else "")


def _fmt_tokens(toks: list[str], focus: int, width: int = 14) -> str:
    if len(toks) <= 2 * width:
        return " ".join(toks)
    lo = max(0, focus - width)
    hi = min(len(toks), focus + width)
    return ("... " if lo else "") + " ".join(toks[lo:hi]) + (" ..." if hi < len(toks) else "")


def compare_transactions(rel: str, truth_path: Path, test_path: Path, opts: Options) -> Result:
    res = Result(rel)
    ra, _ = parse_transaction(truth_path)
    rb, _ = parse_transaction(test_path)

    by_section = defaultdict(lambda: [0, 0])
    for k in ra:
        by_section[k[0]][0] += 1
    for k in rb:
        by_section[k[0]][1] += 1
    counts = ", ".join(f"{s}: {n_a}" if n_a == n_b else f"{s}: truth={n_a} test={n_b}" for s, (n_a, n_b) in by_section.items())
    res.summary.append(counts)

    only_a = [k for k in ra if k not in rb]
    only_b = [k for k in rb if k not in ra]
    if only_a:
        lines = "\n".join(f"  {_fmt_key(k)}: {_fmt_tokens(ra[k], 0)}" for k in only_a[: opts.samples])
        res.fail(f"{len(only_a)} records only in truth", f"records only in truth:\n{lines}")
    if only_b:
        lines = "\n".join(f"  {_fmt_key(k)}: {_fmt_tokens(rb[k], 0)}" for k in only_b[: opts.samples])
        res.fail(f"{len(only_b)} records only in test", f"records only in test:\n{lines}")

    differ = []
    for k, toks in ra.items():
        if k in rb:
            ok, pos = _tokens_equal(toks, rb[k], opts)
            if not ok:
                differ.append((k, pos))
    if differ:
        per_sec = Counter(k[0] for k, _ in differ)
        res.fail(f"{len(differ)} matched records differ ({dict(per_sec)})")
        lines = []
        for k, pos in sorted(differ, key=lambda t: t[0][:-1])[: opts.samples]:
            lines.append(f"  {_fmt_key(k)} (first diff at token {pos})")
            lines.append(f"    truth: {_fmt_tokens(ra[k], pos)}")
            lines.append(f"    test : {_fmt_tokens(rb[k], pos)}")
        res.details.append("differing records:\n" + "\n".join(lines))
    return res


# --------------------------------------------------------------------------- #
# Driver
# --------------------------------------------------------------------------- #
def discover(truth: Path, test: Path) -> list[tuple[str, str, list[str] | None]]:
    """Return (relative path, kind, keys) for files in truth and/or test."""
    found: dict[str, tuple[str, list[str] | None]] = {}
    for root in (truth, test):
        for pattern, keys in TABULAR_SPECS:
            for p in root.glob(pattern):
                found.setdefault(p.relative_to(root).as_posix(), ("table", keys))
        for pattern in TRANSACTION_GLOBS:
            for p in root.glob(pattern):
                found.setdefault(p.relative_to(root).as_posix(), ("transaction", None))
    return [(rel, kind, keys) for rel, (kind, keys) in sorted(found.items())]


def run(truth: Path, test: Path, opts: Options, only: list[str] | None) -> list[Result]:
    results = []
    for rel, kind, keys in discover(truth, test):
        if only and not any(fnmatch.fnmatch(rel, pat) for pat in only):
            continue
        tp, sp = truth / rel, test / rel
        if not tp.exists():
            results.append(Result(rel, "FAIL", ["file only in test output (not in truth)"]))
            continue
        if not sp.exists():
            results.append(Result(rel, "MISSING", ["file missing from test output"]))
            continue
        print(f"  comparing {rel} ...", file=sys.stderr, flush=True)
        try:
            if kind == "table":
                results.append(compare_tables(rel, tp, sp, keys, opts))
            else:
                results.append(compare_transactions(rel, tp, sp, opts))
        except Exception as exc:  # report and keep going
            results.append(Result(rel, "ERROR", [f"{type(exc).__name__}: {exc}"]))
    return results


def render(results: list[Result], truth: Path, test: Path, opts: Options) -> str:
    out = [
        f"truth: {truth}",
        f"test : {test}",
        f"tolerance: rtol={opts.rtol} atol={opts.atol} geom_tol={opts.geom_tol}",
        "",
    ]
    width = max((len(r.path) for r in results), default=10)
    for r in results:
        out.append(f"{r.status:<7} {r.path:<{width}}  {'; '.join(r.summary)}")
    tally = Counter(r.status for r in results)
    out.append("")
    out.append("totals: " + ", ".join(f"{k}={v}" for k, v in sorted(tally.items())))
    detailed = [r for r in results if r.details]
    if detailed:
        out.append("")
        out.append("=" * 100)
        out.append("DETAILS")
        for r in detailed:
            out.append("=" * 100)
            out.append(f"{r.status} {r.path}")
            for d in r.details:
                out.append("-" * 60)
                out.append(d)
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("test_dir", type=Path, help="network_builder output directory to check")
    ap.add_argument("--truth", type=Path, default=DEFAULT_TRUTH, help=f"reference directory (default {DEFAULT_TRUTH})")
    ap.add_argument("--rtol", type=float, default=1e-6, help="relative float tolerance (default 1e-6)")
    ap.add_argument("--atol", type=float, default=1e-6, help="absolute float tolerance (default 1e-6)")
    ap.add_argument("--geom-tol", type=float, default=1e-4, help="geometry coordinate tolerance, CRS units (default 1e-4)")
    ap.add_argument("--samples", type=int, default=5, help="sample rows per difference (default 5)")
    ap.add_argument("--max-cols", type=int, default=10, help="differing columns detailed per file (default 10)")
    ap.add_argument("--keep-index-cols", action="store_true", help="also compare 'Unnamed: N' pandas index columns")
    ap.add_argument("--only", action="append", help="fnmatch pattern on relative path; repeatable")
    ap.add_argument("--report", type=Path, help="also write the report to this file")
    args = ap.parse_args(argv)

    for d in (args.truth, args.test_dir):
        if not d.is_dir():
            ap.error(f"not a directory: {d}")

    opts = Options(args.rtol, args.atol, args.geom_tol, args.samples, args.max_cols, args.keep_index_cols)
    results = run(args.truth, args.test_dir, opts, args.only)
    if not results:
        print("no files matched", file=sys.stderr)
        return 1
    text = render(results, args.truth, args.test_dir, opts)
    print(text)
    if args.report:
        args.report.write_text(text, encoding="utf-8")
    return 0 if all(r.status in ("PASS", "WARN") for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
