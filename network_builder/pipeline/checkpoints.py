"""Stage checkpoints: the tables each stage produced, saved as parquet.

Layout under the checkpoint dir (config.checkpoint_dir, by default
<output_dir>/checkpoints):

    manifest.json
    <stage>/<attr>.parquet                  run-scope stages
    <period>/<stage>/<attr>.parquet         period stages
    .../<attr>__<key>.parquet               one file per key of a dict (hov_tables)

GeoDataFrames are written as GeoParquet, so the CRS is kept. Every file and
the manifest are written to a temporary file and renamed, so a crash never
leaves a half-written file.

manifest.json:

    {"config_hash": ..., "git_commit": ..., "started_at": ...,
     "resumes": [{"started_at", "git_commit", "start_at", "periods"}, ...],
     "stages": {"03_thin_network": {...}, "AM/12_build_model_links": {...}}}

with, per stage (and period): completed_at, and per table its path
(relative to the checkpoint dir), kind (geo, plain, or plain-geo for a
plain DataFrame with geometry columns), rows, schema and
validation ("pass", "warn" or "off").
"""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

import pandas as pd

MANIFEST = "manifest.json"

# The files whose content decides the build (besides the code and inputs).
CONFIG_FILES = (
    "config.yaml",
    "tables_config.yaml",
    "modes.txt",
    "vehicles.txt",
    "emme_bank_dimensions.json",
)


class CheckpointError(RuntimeError):
    """A checkpoint cannot be written, or a resume cannot use the checkpoints."""


def config_hash(configs_dir, schema_file=None) -> str:
    """sha256 over CONFIG_FILES in configs_dir and the schema file (a
    missing file counts as empty)."""
    digest = hashlib.sha256()
    files = [(name, Path(configs_dir) / name) for name in CONFIG_FILES]
    if schema_file:
        files.append(("schema_file", Path(schema_file)))
    for name, path in files:
        digest.update(name.encode())
        digest.update(b"\0")
        if path.exists():
            digest.update(path.read_bytes())
        digest.update(b"\0")
    return digest.hexdigest()


def git_commit() -> str | None:
    """HEAD of the repository holding this package (+ "-dirty"), or None."""
    repo = Path(__file__).resolve().parents[2]
    try:
        head = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=repo, capture_output=True, text=True, check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None
    return head + ("-dirty" if dirty else "")


def stage_key(stage_name, period=None) -> str:
    return stage_name if period is None else f"{period}/{stage_name}"


def _now() -> str:
    return datetime.datetime.now().isoformat(timespec="seconds")


def _atomic_write_bytes(path: Path, write) -> None:
    """Call write(tmp_path), then rename tmp_path to path."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        write(tmp)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def unsupported_columns(df) -> dict[str, str]:
    """Columns parquet cannot store as they are: {column: reason}.

    Object columns must hold only strings (and nulls). Anything else
    (mixed types, lists, arrays, shapely objects outside the geometry
    column) would be converted or refused by pyarrow, so it is reported
    instead.
    """
    import geopandas as gpd

    geometry = getattr(df, "_geometry_column_name", None) if isinstance(df, gpd.GeoDataFrame) else None
    bad = {}
    for column in df.columns:
        if not isinstance(column, str):
            bad[str(column)] = f"column name {column!r} is not a string"
            continue
        if column == geometry or df[column].dtype != object:
            continue
        values = df[column].dropna()
        types = sorted({type(v).__name__ for v in values if not isinstance(v, str)})
        if types:
            bad[column] = "object column holds " + ", ".join(types) + " values"
    if len(set(df.columns)) != len(df.columns):
        dupes = sorted({str(c) for c in df.columns if list(df.columns).count(c) > 1})
        bad[", ".join(dupes)] = "duplicate column names"
    return bad


class CheckpointStore:
    """Reads and writes the checkpoint dir and its manifest."""

    def __init__(self, directory, config_hash=None):
        self.dir = Path(directory)
        self.config_hash = config_hash  # of the current configs
        self.manifest = self._read_manifest()

    # ------------------------------------------------------------------ #
    # manifest
    # ------------------------------------------------------------------ #
    @property
    def manifest_path(self) -> Path:
        return self.dir / MANIFEST

    def _read_manifest(self):
        if not self.manifest_path.exists():
            return None
        with open(self.manifest_path) as f:
            return json.load(f)

    def _write_manifest(self):
        text = json.dumps(self.manifest, indent=2)
        _atomic_write_bytes(self.manifest_path, lambda p: p.write_text(text))

    def entry(self, stage_name, period=None):
        if not self.manifest:
            return None
        return self.manifest["stages"].get(stage_key(stage_name, period))

    def entries_for(self, stage_name):
        """{period or None: entry} for every saved run of stage_name."""
        found = {}
        for key, entry in (self.manifest or {}).get("stages", {}).items():
            period, _, name = key.rpartition("/")
            if name == stage_name:
                found[period or None] = entry
        return found

    # ------------------------------------------------------------------ #
    # starting a run
    # ------------------------------------------------------------------ #
    def start_full_run(self):
        """Remove every checkpoint and start a new manifest."""
        if self.dir.exists():
            shutil.rmtree(self.dir)
        self.dir.mkdir(parents=True)
        self.manifest = {
            "config_hash": self.config_hash,
            "git_commit": git_commit(),
            "started_at": _now(),
            "resumes": [],
            "stages": {},
        }
        self._write_manifest()

    def check_resume(self, force=False, logger=None):
        """Raise CheckpointError unless a resume can use this checkpoint dir."""
        if self.manifest is None:
            raise CheckpointError(
                f"Cannot resume: no checkpoint manifest at {self.manifest_path}. "
                "Run the full build first (save_checkpoints: true)."
            )
        if self.manifest.get("config_hash") != self.config_hash:
            message = (
                "The configs (config.yaml, tables_config.yaml, modes.txt, "
                "vehicles.txt, emme_bank_dimensions.json, schema file) differ "
                "from those of "
                f"the run that saved the checkpoints in {self.dir}"
            )
            if not force:
                raise CheckpointError(
                    f"Cannot resume: {message}. Run the full build, or pass "
                    "--force to resume anyway."
                )
            if logger is not None:
                logger.warning("%s; resuming anyway (--force).", message)

    def start_resume(self, drop_keys, start_at, periods):
        """Record the resume and forget the checkpoints it will rewrite.

        drop_keys: manifest stage keys from the resume point onward; their
        entries and files are removed so the manifest never mixes tables
        from two runs.
        """
        for key in drop_keys:
            entry = self.manifest["stages"].pop(key, None)
            if entry is None:
                continue
            for table in entry["tables"].values():
                path = self.dir / table["path"]
                if path.exists():
                    path.unlink()
        self.manifest.setdefault("resumes", []).append(
            {
                "started_at": _now(),
                "git_commit": git_commit(),
                "start_at": start_at,
                "periods": list(periods),
            }
        )
        self._write_manifest()

    # ------------------------------------------------------------------ #
    # tables
    # ------------------------------------------------------------------ #
    def save_stage(self, stage_name, period, tables):
        """Write tables and record the stage in the manifest.

        tables: [(name, df, schema_name, validation)], where name is the
        attribute, or "<attr>__<key>" for a key of a dict of tables.
        """
        import geopandas as gpd

        label = stage_name if period is None else f"{stage_name} [{period}]"
        folder = Path(stage_name) if period is None else Path(period) / stage_name
        records = {}
        for name, df, schema_name, validation in tables:
            bad = unsupported_columns(df)
            if bad:
                details = "; ".join(f"{col}: {why}" for col, why in bad.items())
                raise CheckpointError(
                    f"Cannot checkpoint table '{name}' of stage {label}: {details}"
                )
            rel = folder / f"{name}.parquet"
            to_write = df
            if isinstance(df, gpd.GeoDataFrame):
                kind = "geo"
            else:
                geo_columns = [
                    c for c in df.columns if isinstance(df[c].dtype, gpd.array.GeometryDtype)
                ]
                if geo_columns:
                    # A plain DataFrame with geometry columns (e.g. turns):
                    # written as GeoParquet, read back as a plain DataFrame.
                    kind = "plain-geo"
                    to_write = gpd.GeoDataFrame(df, geometry=geo_columns[0])
                else:
                    kind = "plain"
            try:
                _atomic_write_bytes(self.dir / rel, to_write.to_parquet)
            except Exception as exc:  # pyarrow raises several types
                raise CheckpointError(
                    f"Cannot checkpoint table '{name}' of stage {label}: {exc}"
                ) from exc
            records[name] = {
                "path": rel.as_posix(),
                "kind": kind,
                "rows": int(len(df)),
                "schema": schema_name,
                "validation": validation,
            }
        self.manifest["stages"][stage_key(stage_name, period)] = {
            "completed_at": _now(),
            "tables": records,
        }
        self._write_manifest()

    def load_table(self, stage_name, period, entry, name):
        """Read table name of a manifest entry."""
        import geopandas as gpd

        label = stage_name if period is None else f"{stage_name} [{period}]"
        record = entry["tables"].get(name)
        if record is None:
            raise CheckpointError(
                f"Checkpoint of stage {label} has no table '{name}' "
                f"(in {self.dir}); rerun from an earlier stage"
            )
        path = self.dir / record["path"]
        if not path.exists():
            raise CheckpointError(
                f"Checkpoint file for table '{name}' of stage {label} is missing: {path}"
            )
        if record["kind"] == "geo":
            return gpd.read_parquet(path)
        if record["kind"] == "plain-geo":
            return pd.DataFrame(gpd.read_parquet(path))
        return pd.read_parquet(path)

    def valid_entry(self, stage_name, period=None):
        """The manifest entry if every one of its files exists, else None."""
        entry = self.entry(stage_name, period)
        if entry is None:
            return None
        for table in entry["tables"].values():
            if not (self.dir / table["path"]).exists():
                return None
        return entry
