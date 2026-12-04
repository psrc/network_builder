"""Schema validation in the Pipeline runner, with fake stages (no Emme, no data)."""

import logging
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip("geopandas")  # network_builder.schemas imports it
import pandera.errors as pa_errors  # noqa: E402
from pandera.pandas import DataFrameModel, Field  # noqa: E402
from pandera.typing import Series  # noqa: E402

from network_builder.pipeline import BuildContext, Pipeline, Stage  # noqa: E402


class Ids(DataFrameModel):
    id: Series[int] = Field(unique=True)

    class Config:
        coerce = True
        strict = False


class Produce(Stage):
    def __init__(self, name, attr, df, requires=None, scope="run"):
        self.name = name
        self.scope = scope
        self.attr = attr
        self.df = df
        self.requires = requires or {}
        self.produces = {attr: Ids}

    def run(self, ctx, period_state=None):
        target = period_state if self.scope == "period" else ctx
        setattr(target, self.attr, self.df)


def make_ctx(tmp_path, mode="warn", periods=()):
    return BuildContext(
        config=SimpleNamespace(time_periods=list(periods), schema_validation=mode),
        file_system=SimpleNamespace(log_dir=Path(tmp_path)),
        logger=logging.getLogger("test_runner_validation"),
    )


BAD = pd.DataFrame({"id": [1.0, 1.0], "x": [1, 2]})
GOOD = pd.DataFrame({"id": [1, 2]})


def test_warn_logs_writes_failures_and_keeps_values(tmp_path, caplog):
    ctx = make_ctx(tmp_path)
    with caplog.at_level(logging.WARNING, logger="test_runner_validation"):
        Pipeline([Produce("01_bad", "edges", BAD)], []).run(ctx)
    assert ctx.edges.id.dtype == "float64"  # not the coerced copy
    assert list(ctx.edges.columns) == ["id"]  # trimmed to the schema
    assert (tmp_path / "schema_failures" / "01_bad__edges.csv").exists()
    assert "Schema 01_bad__edges (Ids): id field_uniqueness failed for 2 row(s)" in caplog.text


def test_error_mode_raises(tmp_path):
    with pytest.raises(pa_errors.SchemaErrors):
        Pipeline([Produce("01_bad", "edges", BAD)], []).run(make_ctx(tmp_path, "error"))


def test_off_mode_skips(tmp_path):
    Pipeline([Produce("01_bad", "edges", BAD)], []).run(make_ctx(tmp_path, "off"))
    assert not (tmp_path / "schema_failures").exists()


def test_period_tables_named_by_period(tmp_path):
    ctx = make_ctx(tmp_path, periods=["AM"])
    stage = Produce("12_links", "model_links", BAD, scope="period")
    Pipeline([], [stage]).run(ctx)
    assert (tmp_path / "schema_failures" / "12_links__AM__model_links.csv").exists()


def test_inputs_validated_only_for_first_stage(tmp_path):
    ctx = make_ctx(tmp_path)
    ctx.junctions = BAD  # set before the run: only the first stage checks it
    first = Produce("01_a", "edges", GOOD, requires={"junctions": Ids})
    second = Produce("02_b", "turns", GOOD, requires={"junctions": Ids})
    Pipeline([first, second], []).run(ctx)
    files = sorted(p.name for p in (tmp_path / "schema_failures").iterdir())
    assert files == ["01_a__junctions.csv"]


def test_keyed_dict_validated_per_key(tmp_path):
    from network_builder.schemas import KEYED_SCHEMAS

    class HovStage(Stage):
        name = "06_hov"
        produces = {"hov_tables": None}

        def run(self, ctx, period_state=None):
            ctx.hov_tables = {"hov_edges": pd.DataFrame({"x": [1]}), "other": 1}

    Pipeline([HovStage()], []).run(make_ctx(tmp_path))
    assert "hov_edges" in KEYED_SCHEMAS["hov_tables"]
    written = [p.name for p in (tmp_path / "schema_failures").iterdir()]
    assert written == ["06_hov__hov_tables.hov_edges.csv"]


def test_trim_runs_even_with_validation_off(tmp_path):
    ctx = make_ctx(tmp_path, "off")
    Pipeline([Produce("01_a", "edges", BAD)], []).run(ctx)
    assert list(ctx.edges.columns) == ["id"]
    assert list(BAD.columns) == ["id", "x"]  # the stage's frame is not changed


def test_period_tables_trimmed_on_the_period_state(tmp_path):
    ctx = make_ctx(tmp_path, periods=["AM"])
    Pipeline([], [Produce("12_links", "model_links", BAD, scope="period")]).run(ctx)
    assert list(ctx.periods["AM"].model_links.columns) == ["id"]
    assert not hasattr(ctx, "model_links")  # set on the period state only


def test_valid_table_passed_on_with_coerced_dtypes(tmp_path):
    ctx = make_ctx(tmp_path)
    Pipeline([Produce("01_ok", "edges", pd.DataFrame({"id": [1.0, 2.0]}))], []).run(ctx)
    assert ctx.edges.id.dtype == "int64"  # the validated copy


def test_invalid_table_left_as_it_was_in_warn_mode(tmp_path):
    ctx = make_ctx(tmp_path)
    Pipeline([Produce("01_bad", "edges", BAD)], []).run(ctx)
    assert ctx.edges.id.dtype == "float64"
