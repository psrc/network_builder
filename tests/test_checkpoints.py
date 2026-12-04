"""Checkpoints and resuming, with fake stages and a temp folder (no Emme, no data)."""

import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

gpd = pytest.importorskip("geopandas")
pytest.importorskip("pyarrow")
from pandera.pandas import DataFrameModel, Field  # noqa: E402
from pandera.typing import Series  # noqa: E402
from shapely.geometry import Point  # noqa: E402

from network_builder.pipeline import BuildContext, PeriodState, Pipeline, Stage  # noqa: E402
from network_builder.pipeline.checkpoints import (  # noqa: E402
    CheckpointError,
    CheckpointStore,
    config_hash,
)


class Ids(DataFrameModel):
    id: Series[int] = Field(unique=True)

    class Config:
        coerce = True
        strict = False


def table(tag, n=2):
    return pd.DataFrame({"id": range(n), "tag": [tag] * n})


def geo_table(tag):
    return gpd.GeoDataFrame(
        {"id": [1, 2], "tag": [tag, tag]}, geometry=[Point(0, 0), Point(1, 1)], crs=2285
    )


class Fake(Stage):
    """Sets each produced attribute with make(name, period); records its runs."""

    def __init__(self, name, scope="run", produces=(), requires=(), calls=None,
                 always_run=False, when=None, make=None):
        self.name = name
        self.scope = scope
        self.produces = produces if isinstance(produces, dict) else dict.fromkeys(produces)
        self.requires = dict.fromkeys(requires)
        self.calls = calls if calls is not None else []
        self.always_run = always_run
        self._when = when
        self._make = make or (lambda name, period: table(f"{self.name}:{period}"))

    def enabled(self, ctx, period=None):
        return True if self._when is None else self._when(ctx, period)

    def run(self, ctx, period_state=None):
        period = period_state.time_period if period_state is not None else None
        self.calls.append((self.name, period))
        for name in self.produces:
            target = period_state if period_state is not None and hasattr(PeriodState, name) else ctx
            setattr(target, name, self._make(name, period))


def make_ctx(tmp_path, periods=("AM", "MD"), mode="warn"):
    return BuildContext(
        config=SimpleNamespace(time_periods=list(periods), schema_validation=mode),
        file_system=SimpleNamespace(log_dir=Path(tmp_path) / "logs"),
        logger=logging.getLogger("test_checkpoints"),
    )


def stages(calls):
    run_stages = [
        Fake("01_edges", produces={"edges": Ids}, calls=calls),
        Fake("02_bank", produces=[], calls=calls, always_run=True),
        Fake("03_junctions", produces=["junctions"], requires=["edges"], calls=calls,
             make=lambda name, period: geo_table("j")),
    ]
    period_stages = [
        Fake("10_links", "period", produces={"model_links": Ids}, calls=calls),
        Fake("11_write", "period", requires=["model_links"], calls=calls, always_run=True),
        Fake("12_nodes", "period", produces=["model_nodes"], calls=calls),
    ]
    return run_stages, period_stages


def pipeline(tmp_path, calls, hash_="h1"):
    store = CheckpointStore(tmp_path / "ckpt", config_hash=hash_)
    return Pipeline(*stages(calls), checkpoints=store)


def full_run(tmp_path, **kwargs):
    calls = []
    ctx = pipeline(tmp_path, calls).run(make_ctx(tmp_path), **kwargs)
    return ctx, calls


# --------------------------------------------------------------------------- #
def test_full_run_saves_tables_and_manifest(tmp_path):
    full_run(tmp_path)
    ckpt = tmp_path / "ckpt"
    manifest = json.loads((ckpt / "manifest.json").read_text())
    assert manifest["config_hash"] == "h1"
    assert {"git_commit", "started_at"} <= set(manifest)
    edges = manifest["stages"]["01_edges"]["tables"]["edges"]
    assert edges == {"path": "01_edges/edges.parquet", "kind": "plain", "rows": 2,
                     "schema": "Ids", "validation": "pass"}
    assert manifest["stages"]["03_junctions"]["tables"]["junctions"]["kind"] == "geo"
    assert "AM/10_links" in manifest["stages"] and "MD/12_nodes" in manifest["stages"]
    assert (ckpt / "MD" / "10_links" / "model_links.parquet").exists()
    assert manifest["stages"]["02_bank"]["tables"] == {}  # ran, nothing to save
    assert not list(ckpt.rglob("*.tmp"))


def test_plain_frame_with_geometry_column_round_trips(tmp_path):
    """Like turns: a DataFrame (not a GeoDataFrame) with a geometry column."""
    plain = pd.DataFrame(geo_table("t")).set_index("id")
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    store.start_full_run()
    store.save_stage("04_turns", None, [("turns", plain, None, None)])
    entry = store.entry("04_turns")
    assert entry["tables"]["turns"]["kind"] == "plain-geo"
    loaded = store.load_table("04_turns", None, entry, "turns")
    assert type(loaded) is pd.DataFrame
    assert loaded["geometry"].values.crs.to_epsg() == 2285
    pd.testing.assert_frame_equal(loaded, plain)


def test_validation_result_recorded_as_warn(tmp_path):
    calls = []
    run_stages = [Fake("01_edges", produces={"edges": Ids}, calls=calls,
                       make=lambda n, p: pd.DataFrame({"id": [1, 1]}))]
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path))
    assert store.entry("01_edges")["tables"]["edges"]["validation"] == "warn"


def test_dict_of_tables_saved_per_key_and_loaded_back(tmp_path):
    def make(name, period):
        return {"hov_edges": table("h"), "hov_junctions": geo_table("hj"), "note": "x"}

    calls = []
    run_stages = [Fake("06_hov", produces=["hov_tables"], calls=calls, make=make),
                  Fake("07_next", produces=["turns"], calls=calls)]
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path))
    assert set(store.entry("06_hov")["tables"]) == {"hov_tables__hov_edges", "hov_tables__hov_junctions"}

    calls.clear()
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    ctx = Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path), start_at="07_next")
    assert calls == [("07_next", None)]
    assert list(ctx.hov_tables) == ["hov_edges", "hov_junctions"]
    assert ctx.hov_tables["hov_junctions"].crs.to_epsg() == 2285


def test_resume_loads_earlier_tables_and_runs_output_stages(tmp_path):
    first, _ = full_run(tmp_path)
    calls = []
    ctx = pipeline(tmp_path, calls).run(make_ctx(tmp_path), start_at="03_junctions")
    # 01 loaded, 02 always runs, 03 onward run
    assert calls[:2] == [("02_bank", None), ("03_junctions", None)]
    assert ("01_edges", None) not in calls
    pd.testing.assert_frame_equal(ctx.edges, first.edges)


def test_resume_at_period_stage_loads_run_stages_and_each_period_resumes(tmp_path):
    first, _ = full_run(tmp_path)
    calls = []
    ctx = pipeline(tmp_path, calls).run(make_ctx(tmp_path), start_at="12_nodes")
    assert calls == [
        ("02_bank", None),
        ("11_write", "AM"),
        ("12_nodes", "AM"),
        ("11_write", "MD"),
        ("12_nodes", "MD"),
    ]
    pd.testing.assert_frame_equal(ctx.periods["MD"].model_links, first.periods["MD"].model_links)
    assert ctx.junctions.crs.to_epsg() == 2285
    from geopandas.testing import assert_geodataframe_equal

    assert_geodataframe_equal(ctx.junctions, first.junctions)


def test_resume_refused_when_config_hash_differs(tmp_path, caplog):
    full_run(tmp_path)
    store = CheckpointStore(tmp_path / "ckpt", config_hash="h2")
    with pytest.raises(CheckpointError, match="--force"):
        store.check_resume()
    with caplog.at_level(logging.WARNING, logger="test_checkpoints"):
        store.check_resume(force=True, logger=logging.getLogger("test_checkpoints"))
    assert "resuming anyway" in caplog.text


def test_resume_without_manifest_refused(tmp_path):
    with pytest.raises(CheckpointError, match="no checkpoint manifest"):
        CheckpointStore(tmp_path / "nothing", "h1").check_resume()


def test_missing_checkpoint_file_named(tmp_path):
    full_run(tmp_path)
    (tmp_path / "ckpt" / "01_edges" / "edges.parquet").unlink()
    with pytest.raises(CheckpointError, match="table 'edges' of stage 01_edges is missing"):
        pipeline(tmp_path, []).run(make_ctx(tmp_path), start_at="03_junctions")


def test_missing_stage_checkpoint_named(tmp_path):
    full_run(tmp_path, stop_after="03_junctions")
    with pytest.raises(CheckpointError, match=r"no checkpoint for stage 10_links \[AM\]"):
        pipeline(tmp_path, []).run(make_ctx(tmp_path), start_at="12_nodes")


def test_stop_after_stops_and_saves(tmp_path):
    ctx, calls = full_run(tmp_path, stop_after="10_links")
    assert calls[-1] == ("10_links", "MD")
    assert ("11_write", "AM") not in calls
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    assert store.entry("10_links", "MD") is not None
    assert store.entry("12_nodes", "AM") is None

    calls = []
    pipeline(tmp_path, calls).run(make_ctx(tmp_path), start_at="11_write")
    assert ("10_links", "AM") not in calls and ("12_nodes", "MD") in calls


def test_stop_after_a_run_stage_skips_periods(tmp_path):
    ctx, calls = full_run(tmp_path, stop_after="03_junctions")
    assert calls[-1] == ("03_junctions", None)
    assert ctx.periods == {}


def test_periods_option_runs_and_loads_only_those(tmp_path):
    ctx, calls = full_run(tmp_path, periods=["MD"])
    assert {p for _, p in calls if p} == {"MD"}
    assert list(ctx.periods) == ["MD"]

    full_run(tmp_path)
    calls = []
    ctx = pipeline(tmp_path, calls).run(make_ctx(tmp_path), start_at="12_nodes", periods=["AM"])
    assert list(ctx.periods) == ["AM"]
    assert ("12_nodes", "MD") not in calls
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    assert store.entry("12_nodes", "MD") is not None  # MD's checkpoints kept


def test_unknown_period_refused(tmp_path):
    with pytest.raises(ValueError, match="Unknown time period"):
        full_run(tmp_path, periods=["XX"])


def test_resume_at_run_stage_forgets_period_checkpoints(tmp_path):
    full_run(tmp_path)
    pipeline(tmp_path, []).run(make_ctx(tmp_path), start_at="03_junctions", stop_after="03_junctions")
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    assert store.entry("01_edges") is not None
    assert store.entries_for("10_links") == {}
    assert not (tmp_path / "ckpt" / "AM" / "10_links" / "model_links.parquet").exists()
    assert len(store.manifest["resumes"]) == 1


def test_period_stage_setting_run_table_loaded_from_period_that_ran_it(tmp_path):
    """Like 22_compute_bike_slope: runs on the first period only."""
    calls = []
    run_stages = [Fake("01_edges", produces={"edges": Ids}, calls=calls)]
    period_stages = [
        Fake("10_slope", "period", produces=["bike_slope"], calls=calls,
             when=lambda ctx, period: ctx.bike_slope is None),
        Fake("11_links", "period", produces=["model_links"], calls=calls),
    ]

    def run(**kwargs):
        store = CheckpointStore(tmp_path / "ckpt", "h1")
        return Pipeline(run_stages, period_stages, checkpoints=store).run(make_ctx(tmp_path), **kwargs)

    run()
    calls.clear()
    ctx = run(start_at="11_links", periods=["MD"])
    assert calls == [("11_links", "MD")]
    assert ctx.bike_slope.tag.iloc[0] == "10_slope:AM"


def test_unsupported_column_stops_with_stage_and_column(tmp_path):
    calls = []
    bad = pd.DataFrame({"id": [1, 2], "mixed": [1, "a"], "arrays": [[1], [2]]})
    run_stages = [Fake("01_edges", produces=["edges"], calls=calls, make=lambda n, p: bad)]
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    with pytest.raises(CheckpointError) as exc:
        Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path))
    message = str(exc.value)
    assert "01_edges" in message and "'edges'" in message
    assert "mixed: object column holds int values" in message
    assert "arrays: object column holds list values" in message
    assert not (tmp_path / "ckpt" / "01_edges" / "edges.parquet").exists()


def test_loaded_tables_validated(tmp_path):
    calls = []
    run_stages = [
        Fake("01_edges", produces={"edges": Ids}, calls=calls,
             make=lambda n, p: pd.DataFrame({"id": [1, 1]})),
        Fake("02_next", produces=["turns"], calls=calls),
    ]
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path))
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    Pipeline(run_stages, [], checkpoints=store).run(make_ctx(tmp_path), start_at="02_next")
    assert (tmp_path / "logs" / "schema_failures" / "01_edges__loaded__edges.csv").exists()


def test_no_checkpoints_saved_when_disabled(tmp_path):
    store = CheckpointStore(tmp_path / "ckpt", "h1")
    Pipeline(*stages([]), checkpoints=store, save_checkpoints=False).run(make_ctx(tmp_path))
    assert not (tmp_path / "ckpt").exists()


def test_config_hash_covers_the_config_files(tmp_path):
    (tmp_path / "config.yaml").write_text("a: 1")
    before = config_hash(tmp_path)
    (tmp_path / "modes.txt").write_text("m")
    assert config_hash(tmp_path) != before


# --------------------------------------------------------------------------- #
def test_file_system_resume_keeps_only_checkpoints(tmp_path):
    from network_builder.utils.file_system import FileSystem

    config = SimpleNamespace(output_dir=str(tmp_path / "out"), emme_folder_name="emme",
                             checkpoint_dir=str(tmp_path / "out" / "checkpoints"))
    fs = FileSystem(config, tmp_path)
    (fs.checkpoint_dir).mkdir()
    (fs.checkpoint_dir / "manifest.json").write_text("{}")
    (fs.emme_dir / "bank").write_text("x")
    (fs.shapefile_dir / "AM").mkdir()
    (fs.output_dir / "stray.txt").write_text("x")

    fs = FileSystem(config, tmp_path, wipe_mode="resume")
    assert (fs.checkpoint_dir / "manifest.json").exists()
    assert not (fs.emme_dir / "bank").exists() and fs.emme_dir.exists()
    assert not (fs.shapefile_dir / "AM").exists()
    assert not (fs.output_dir / "stray.txt").exists()

    messages = []
    fs.set_logger(SimpleNamespace(info=messages.append))
    assert any("Keeping checkpoints" in m for m in messages)

    fs = FileSystem(config, tmp_path)  # full: checkpoints go too
    assert not fs.checkpoint_dir.exists()


# --------------------------------------------------------------------------- #
class Holder:
    """Stands in for NetworkData: an object holding tables as attributes."""

    def __init__(self, **tables):
        self.__dict__.update(tables)


class HolderStage(Fake):
    def tables_of(self, name, value):
        return dict(vars(value))

    def with_tables(self, ctx, name, value, tables):
        if value is None:
            return Holder(**tables)
        for key, table in tables.items():
            setattr(value, key, table)
        return value


def test_object_holding_tables_saved_per_table_and_rebuilt_on_load(tmp_path):
    calls = []
    inputs = Holder(gdf_edges=geo_table("in"), df_tolls=table("t"))

    def run(**kwargs):
        stages_ = [
            HolderStage("00_inputs", produces=["network_data"], requires=["network_data"],
                        calls=calls, make=lambda n, p: ctx.network_data),
            Fake("01_edges", produces={"edges": Ids}, requires=["network_data"], calls=calls),
        ]
        store = CheckpointStore(tmp_path / "ckpt", "h1")
        return Pipeline(stages_, [], checkpoints=store).run(ctx, **kwargs)

    ctx = make_ctx(tmp_path)
    ctx.network_data = inputs
    run()
    entry = CheckpointStore(tmp_path / "ckpt", "h1").entry("00_inputs")
    assert set(entry["tables"]) == {"network_data__gdf_edges", "network_data__df_tolls"}

    calls.clear()
    ctx = make_ctx(tmp_path)  # network_data not read: comes from the checkpoint
    run(start_at="01_edges")
    assert calls == [("01_edges", None)]
    assert isinstance(ctx.network_data, Holder)
    assert ctx.network_data.gdf_edges.crs.to_epsg() == 2285
    pd.testing.assert_frame_equal(ctx.network_data.df_tolls, inputs.df_tolls)


def test_network_data_tables_round_trip():
    from network_builder.utils.data_sources import NetworkData

    data = NetworkData.from_tables("cfg", "tables_cfg", {"df_tolls": table("t"), "gdf_zones": geo_table("z")})
    assert data.config == "cfg" and data.gdf_ProjectRoutes is None
    assert set(data.tables()) == {"df_tolls", "gdf_zones"}


def test_validate_inputs_stage_checks_trims_and_checkpoints_network_data(tmp_path):
    pytest.importorskip("inro.emme")  # stages.py imports the Emme modules
    from network_builder.pipeline.stages import ValidateInputsStage
    from network_builder.schemas import KEYED_SCHEMAS, INPUT_SCHEMAS

    stage = ValidateInputsStage()
    assert stage.produces == {"network_data": None} and not stage.always_run
    assert KEYED_SCHEMAS["network_data"] is INPUT_SCHEMAS
