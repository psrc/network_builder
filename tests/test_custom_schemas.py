"""An implementation's own schemas: config schema_file or run --schema
(network_builder/schemas/custom.py)."""

from __future__ import annotations

import shutil
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("geopandas")

import network_builder.schemas as S  # noqa: E402
from network_builder.schemas.custom import SchemaFileError, check_time_periods  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SMALL = ROOT / "tests" / "fixtures" / "small_network"
PERIODS = ["AM", "MD", "PM", "EV", "NI"]

HEADER = """\
from typing import Optional

from pandera.pandas import DataFrameModel, Field
from pandera.typing import Series

import network_builder.schemas as base
"""
EDGE_CHAIN = """
class ScenarioEdges(Edges, base.ScenarioEdges):
    pass

class ThinnedEdges(ScenarioEdges, base.ThinnedEdges):
    pass

class HOVFlaggedEdges(ThinnedEdges, base.HOVFlaggedEdges):
    pass

class HOVEdges(HOVFlaggedEdges, base.HOVEdges):
    pass

class TransRefEdges(Edges, base.TransRefEdges):
    pass
"""
EXTRA_EDGES = """
class Edges(base.Edges):
    Extra: Optional[Series[int]] = Field(metadata={"thin_compare": True})
"""


def schema_file(tmp_path, body, name="schemas.py"):
    path = tmp_path / name
    path.write_text(HEADER + textwrap.dedent(body))
    return path


def test_no_file_is_the_package_schemas():
    schemas = S.load_schemas()
    assert schemas.Edges is S.Edges and schemas.get("FinalLinks") is S.FinalLinks
    assert schemas.replaced == [] and schemas.path is None


def test_file_classes_replace_the_package_ones(tmp_path):
    path = schema_file(tmp_path, EXTRA_EDGES + EDGE_CHAIN + """
class _Helper(DataFrameModel):  # helpers start with _
    x: Series[int]
""")
    schemas = S.load_schemas(path)
    assert schemas.replaced == ["Edges", "HOVEdges", "HOVFlaggedEdges", "ScenarioEdges", "ThinnedEdges", "TransRefEdges"]
    assert schemas.Junctions is S.Junctions  # not in the file: the package's
    for name in ("ScenarioEdges", "HOVEdges", "TransRefEdges"):
        columns = schemas.get(name).to_schema().columns
        assert set(getattr(S, name).to_schema().columns) | {"Extra"} == set(columns)
    assert "Extra" in S.thin_compare_columns(schemas.ThinnedEdges)
    assert schemas.ScenarioEdges.to_schema().columns["PSRCEdgeID"].unique


def test_any_table_can_be_replaced(tmp_path):
    path = schema_file(tmp_path, """
class TransitLines(base.TransitLines):
    NotInTheInputs: Series[str]
""")
    schemas = S.load_schemas(path)
    assert schemas.replaced == ["TransitLines"]
    assert "NotInTheInputs" in schemas.TransitLines.to_schema().columns


def test_replaced_edges_without_the_chain_is_refused(tmp_path):
    path = schema_file(tmp_path, EXTRA_EDGES)
    with pytest.raises(SchemaFileError, match="ScenarioEdges must subclass the file's Edges"):
        S.load_schemas(path)


def test_unknown_class_name_is_refused(tmp_path):
    path = schema_file(tmp_path, """
class Edgez(base.Edges):
    pass
""")
    with pytest.raises(SchemaFileError, match="Edgez is not a schema name"):
        S.load_schemas(path)


def test_unpaired_directional_column_is_refused(tmp_path):
    path = schema_file(tmp_path, """
class Edges(base.Edges):
    IJWidth: Optional[Series[float]] = Field(metadata={"directional": True})
""" + EDGE_CHAIN)
    with pytest.raises(SchemaFileError, match="without a partner: \\['IJWidth'\\]"):
        S.load_schemas(path)


def test_broken_or_missing_file_is_refused(tmp_path):
    with pytest.raises(SchemaFileError, match="not found"):
        S.load_schemas(tmp_path / "nope.py")
    path = schema_file(tmp_path, "class Edges(base.Edges:\n")
    with pytest.raises(SchemaFileError, match="Cannot load schema file"):
        S.load_schemas(path)


def test_time_period_without_edge_columns_is_refused():
    check_time_periods(S.load_schemas(), PERIODS)
    with pytest.raises(SchemaFileError, match="time period\\(s\\) \\['XX'\\]"):
        check_time_periods(S.load_schemas(), ["AM", "XX"])
    with pytest.raises(SchemaFileError):
        S.schemas_for(SimpleNamespace(schema_file=None, time_periods=["AM", "XX"]))


def test_for_config_swaps_only_package_classes(tmp_path):
    path = schema_file(tmp_path, EXTRA_EDGES + EDGE_CHAIN)
    config = SimpleNamespace(schema_file=str(path), time_periods=PERIODS)
    custom = S.schemas_for(config)
    assert S.for_config(S.ThinnedEdges, config) is custom.ThinnedEdges
    assert S.for_config(S.Junctions, config) is S.Junctions
    assert S.for_config(custom.Edges, config) is custom.Edges  # not the package's
    assert S.for_config(S.Edges, None) is S.Edges
    assert S.schemas_for(config) is custom  # loaded once


def copy_configs(tmp_path, **settings):
    import yaml

    configs = tmp_path / "configs"
    shutil.copytree(SMALL / "configs", configs)
    path = configs / "config.yaml"
    config = yaml.safe_load(path.read_text())
    config.update(parquet_dir=str(SMALL), output_dir=str(tmp_path / "out"), **settings)
    path.write_text(yaml.safe_dump(config, sort_keys=False))
    return configs


def test_schema_argument_wins_over_config_key(tmp_path, monkeypatch):
    from network_builder.cli.run import load_config

    configs = copy_configs(tmp_path, schema_file="schemas.py")
    schema_file(configs, EXTRA_EDGES + EDGE_CHAIN)
    assert Path(load_config(configs).schema_file) == configs / "schemas.py"  # relative to configs

    other = schema_file(tmp_path, "", name="other.py")
    monkeypatch.chdir(tmp_path)
    assert Path(load_config(configs, "other.py").schema_file) == other.resolve()  # relative to cwd
    assert load_config(copy_configs(tmp_path / "plain")).schema_file is None


def test_config_hash_includes_the_schema_file(tmp_path):
    from network_builder.pipeline.checkpoints import config_hash

    configs = copy_configs(tmp_path)
    path = schema_file(tmp_path, EXTRA_EDGES + EDGE_CHAIN)
    plain = config_hash(configs)
    with_file = config_hash(configs, str(path))
    assert with_file != plain and config_hash(configs, str(path)) == with_file
    path.write_text(path.read_text() + "\n# changed\n")
    assert config_hash(configs, str(path)) != with_file


def run(configs, *args):
    return subprocess.run(
        [sys.executable, "-m", "network_builder.cli.main", "run", "-c", str(configs), *args],
        capture_output=True, text=True, cwd=ROOT,
    )


def test_bad_schema_file_stops_before_the_build(tmp_path):
    configs = copy_configs(tmp_path)
    bad = schema_file(tmp_path, EXTRA_EDGES)
    result = run(configs, "--schema", str(bad))
    assert result.returncode == 2
    assert "Cannot run" in result.stdout + result.stderr
    assert "ScenarioEdges must subclass" in result.stdout + result.stderr


@pytest.mark.filterwarnings("ignore")
def test_build_uses_the_schema_files_classes(tmp_path):
    """A TransitLines that needs a column the inputs lack stops the build at
    its schema check: the build validated with the file's class."""
    configs = copy_configs(tmp_path)
    path = schema_file(tmp_path, """
class TransitLines(base.TransitLines):
    NotInTheInputs: Series[str]
""")
    result = run(configs, "--schema", str(path))
    assert result.returncode == 1, result.stderr[-3000:]
    log = (tmp_path / "out" / "logs" / "run_log").read_text(errors="replace")
    assert "Build stopped: TransitLines failed its schema checks" in log
    assert "NotInTheInputs" in log
