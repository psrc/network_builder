"""End-to-end builds of the small test network (tests/fixtures/small_network).

The inputs are parquet files cut from the frozen asim 2050 inputs by
scripts/make_small_network.py. The config builds without Emme
(create_emme_network: false), stops on any schema failure
(schema_validation: error) and writes the network files, which are
compared with tests/fixtures/small_network/truth by
scripts/compare_outputs.py.

When a change is meant to change the outputs, rebuild the truth:

    network_builder run -c <copy of the configs with output_dir set>
    then copy its shapefiles/ and build_files/ to tests/fixtures/small_network/truth
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

gpd = pytest.importorskip("geopandas")
pytest.importorskip("pyarrow")

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "small_network"
TRUTH = FIXTURES / "truth"
sys.path.insert(0, str(ROOT / "scripts"))
import compare_outputs  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore")


def make_configs(tmp_path, data_dir=FIXTURES):
    """A copy of the small network's configs reading data_dir and writing
    to tmp_path/out. Returns (configs_dir, output_dir)."""
    import yaml

    configs = tmp_path / "configs"
    shutil.copytree(FIXTURES / "configs", configs)
    output = tmp_path / "out"
    path = configs / "config.yaml"
    config = yaml.safe_load(path.read_text())
    config["parquet_dir"] = str(data_dir)
    config["output_dir"] = str(output)
    path.write_text(yaml.safe_dump(config, sort_keys=False))
    return configs, output


def build(configs, *args):
    """Run `network_builder run -c configs *args` in a fresh process."""
    return subprocess.run(
        [sys.executable, "-m", "network_builder.cli.main", "run", "-c", str(configs), *args],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )


def run_log(output):
    return (output / "logs" / "run_log").read_text(errors="replace")


def assert_matches_truth(output):
    code = compare_outputs.main([str(output), "--truth", str(TRUTH)])
    assert code == 0, f"outputs in {output} differ from {TRUTH} (report above)"


@pytest.fixture(scope="module")
def full_build(tmp_path_factory):
    configs, output = make_configs(tmp_path_factory.mktemp("small_network"))
    result = build(configs)
    assert result.returncode == 0, result.stderr[-3000:]
    return configs, output


def test_full_build_matches_truth(full_build):
    configs, output = full_build
    assert_matches_truth(output)
    log = run_log(output)
    # Emme is off: its three stages are skipped, everything else runs.
    for stage in ("05_create_emme_bank", "25_load_emme_period", "26_export_build_files"):
        assert f"Stage {stage}" not in log
    assert "Stage 06_build_hov_system started" in log
    assert "Schema" not in log  # no schema check failed


def test_resume_from_build_model_links(full_build):
    configs, output = full_build
    result = build(configs, "--start-at", "12_build_model_links")
    assert result.returncode == 0, result.stderr[-3000:]
    log = run_log(output)
    assert "Resuming at stage 12_build_model_links" in log
    # The stages before the resume point are loaded, not run.
    assert "Stage 03_thin_network started" not in log
    assert "Stage 12_build_model_links [AM] started" in log
    assert_matches_truth(output)


def corrupt(tmp_path, layer, change):
    """A copy of the fixtures with change(df) applied to layer."""
    data = tmp_path / "data"
    data.mkdir()
    for path in FIXTURES.glob("*.parquet"):
        shutil.copy(path, data)
    df = gpd.read_parquet(data / f"{layer}.parquet")
    change(df)
    df.to_parquet(data / f"{layer}.parquet", index=False)
    return data


def test_negative_lane_count_stops_the_build(tmp_path):
    def negative_lanes(edges):
        edges.loc[edges.index[0], "IJLanesGPAM"] = -1

    data = corrupt(tmp_path, "TransRefEdges", negative_lanes)
    edge_id = int(gpd.read_parquet(data / "TransRefEdges.parquet")["PSRCEdgeID"].iloc[0])
    configs, output = make_configs(tmp_path, data)

    result = build(configs)

    assert result.returncode == 1
    log = run_log(output)
    assert "Build stopped" in log and "fail checks that stop the build" in log
    assert str(edge_id) in log  # the row is named by its PSRCEdgeID
    assert "Stage 01_flag_project_edges" not in log  # stopped at the inputs


def test_schema_failure_stops_the_build(tmp_path):
    def duplicate_line(lines):
        # Two lines the build reads (model_year 2050, transit_version 2026).
        read = lines.index[(lines["InServiceDate"] == 2050) & (lines["Version"] == 2026)]
        lines.loc[read[1], "LineID"] = lines.loc[read[0], "LineID"]

    data = corrupt(tmp_path, "TransitLines", duplicate_line)
    configs, output = make_configs(tmp_path, data)

    result = build(configs)

    assert result.returncode == 1
    assert "Traceback" not in result.stderr
    log = run_log(output)
    assert "Build stopped: TransitLines failed its schema checks" in log
    assert "LineID" in log
    assert (output / "logs" / "schema_failures").is_dir()


def test_build_with_a_schema_file_matches_truth(tmp_path):
    """The config's schema_file replaces the edge chain with one that has an
    extra optional, compared column (absent from the inputs): same network."""
    import yaml

    configs, output = make_configs(tmp_path)
    (configs / "schemas.py").write_text(
        "from typing import Optional\n"
        "from pandera.pandas import Field\n"
        "from pandera.typing import Series\n"
        "import network_builder.schemas as base\n\n"
        "class Edges(base.Edges):\n"
        "    Extra: Optional[Series[int]] = Field(metadata={'thin_compare': True})\n\n"
        "class ScenarioEdges(Edges, base.ScenarioEdges): pass\n"
        "class ThinnedEdges(ScenarioEdges, base.ThinnedEdges): pass\n"
        "class HOVFlaggedEdges(ThinnedEdges, base.HOVFlaggedEdges): pass\n"
        "class HOVEdges(HOVFlaggedEdges, base.HOVEdges): pass\n"
        "class TransRefEdges(Edges, base.TransRefEdges): pass\n"
    )
    path = configs / "config.yaml"
    config = yaml.safe_load(path.read_text())
    config["schema_file"] = "schemas.py"
    path.write_text(yaml.safe_dump(config, sort_keys=False))

    result = build(configs)

    assert result.returncode == 0, result.stderr[-3000:]
    assert_matches_truth(output)


@pytest.mark.parametrize("blank", ["", " "])
def test_blank_change_type_stops_the_build(tmp_path, blank):
    """Change_Type (the source of a project's FacilityType) cannot be empty
    or blank: the ProjectRoutes schema check stops the build at the inputs."""

    def blank_change_type(routes):
        routes["Change_Type"] = blank

    data = corrupt(tmp_path, "ProjectRoutes", blank_change_type)
    configs, output = make_configs(tmp_path, data)

    result = build(configs)

    assert result.returncode == 1, result.stderr[-3000:]
    assert "Traceback" not in result.stderr
    log = run_log(output)
    assert "Build stopped: ProjectRoutes failed its schema checks" in log
    assert "Change_Type" in log
