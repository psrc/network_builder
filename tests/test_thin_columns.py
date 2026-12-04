"""The columns thinning, link reversal, projects and tolls use come from each
config's edge schemas (time periods + the region's edge_columns.yaml, see
schemas/edge_family.py):

  thinning     compares the thin_compare columns, swaps the directional
               ones, and carries intermediate_keep_columns + the directional
               columns through the merge
  links        reverse the directional columns
  projects     set the directional columns of ProjectRoutes
  tolls        the toll columns of Edges

These replaced the config lists non_dir_columns, dir_columns and
dir_toll_columns; when they were removed, every config's schemas gave
exactly what its lists gave (commit 87dd94d). The counts below pin that
for the regression config.
"""

from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

pytest.importorskip("geopandas")

from network_builder.schemas import (  # noqa: E402
    HOVFlaggedEdges,
    ScenarioEdges,
    columns_with,
    directional_pairs,
    edge_schemas_for,
    thin_compare_columns,
)
from network_builder.schemas.validate import swap_direction  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIRS = sorted(p.parent for p in ROOT.glob("configs/*/config.yaml")) + [
    ROOT / "tests" / "fixtures" / "small_network" / "configs"
]
# The region columns of each config (edge_columns.yaml).
REGION_COLUMNS = {
    "hotspur_2050_asim": {"IJBikeType", "JIBikeType"},
    "hotspur_2050_asim_frozen": {"IJBikeType", "JIBikeType"},
    "psrc_config_plexus": {"IJBikeType", "JIBikeType"},
    "configs": {"IJBikeType", "JIBikeType"},  # the small network
    "psrc_config": {"IJBikeType", "JIBikeType", "Processing_x"},
    "psrc_config_asim": {"IJBikeType", "JIBikeType", "Processing_x"},
    "psrc_config_file_gdb": {"IJBikeType", "JIBikeType", "Processing_x"},
    "Pierce_config": {"IJBikeFacility", "JIBikeFacility", "Channelization", "Processing_x"},
}


def setup(configs_dir):
    """The config's settings and its edge schemas (from its time_periods
    and edge_columns.yaml; some older configs do not load as a whole)."""
    settings = yaml.safe_load((configs_dir / "config.yaml").read_text())
    edge_columns = configs_dir / "edge_columns.yaml"
    config = SimpleNamespace(
        time_periods=settings["time_periods"],
        edge_columns_file=str(edge_columns) if edge_columns.exists() else None,
    )
    return settings, edge_schemas_for(config)


@pytest.mark.parametrize("configs_dir", CONFIG_DIRS, ids=lambda p: p.name)
def test_each_config_has_its_region_columns(configs_dir):
    settings, schemas = setup(configs_dir)
    region = set(schemas.Edges.to_schema().columns) - set(edge_schemas_for(None).Edges.to_schema().columns)
    assert region == REGION_COLUMNS[configs_dir.name]
    assert "dir_columns" not in settings and "non_dir_columns" not in settings


@pytest.mark.parametrize("configs_dir", CONFIG_DIRS, ids=lambda p: p.name)
def test_kept_edge_columns_are_declared(configs_dir):
    """intermediate_keep_columns are carried through thinning: each must be
    an edge column of the config (projRteID is added by ScenarioEdges)."""
    settings, schemas = setup(configs_dir)
    assert set(settings["intermediate_keep_columns"]) <= set(schemas.ScenarioEdges.to_schema().columns)


def test_regression_config_columns():
    settings, schemas = setup(ROOT / "configs" / "hotspur_2050_asim_frozen")
    directional = set(directional_pairs(schemas.ScenarioEdges))
    carried = set(settings["intermediate_keep_columns"]) | directional
    assert len(directional) == 92  # 32 lane, speed, ... columns + 60 tolls
    assert len(columns_with(schemas.Edges, "toll")) == 60
    assert len(directional_pairs(schemas.ProjectRoutes)) == 32
    assert set(directional_pairs(schemas.HOVFlaggedEdges)) == directional
    compared = set(thin_compare_columns(schemas.ScenarioEdges)) & carried
    assert compared - directional == {
        "FacilityType", "NewFacilityType", "LinkType", "projRteID", "Modes",
        "Oneway", "CountID", "CountyID", "Processing",
    }


def test_directional_columns_come_in_pairs():
    for model in (ScenarioEdges, HOVFlaggedEdges):
        pairs = directional_pairs(model)
        assert pairs and all(pairs[other] == column for column, other in pairs.items())
    assert directional_pairs(ScenarioEdges)["IJLanesGPAM"] == "JILanesGPAM"
    assert directional_pairs(ScenarioEdges)["JItollSOVNI"] == "IJtollSOVNI"


def test_directional_columns_are_compared():
    assert set(directional_pairs(ScenarioEdges)) <= set(thin_compare_columns(ScenarioEdges))


def test_unpaired_directional_column_is_refused():
    from pandera.pandas import DataFrameModel, Field
    from pandera.typing import Series

    class OneSided(DataFrameModel):
        IJLanes: Series[int] = Field(metadata={"directional": True})

    with pytest.raises(ValueError, match="without a partner: \\['IJLanes'\\]"):
        directional_pairs(OneSided)
    with pytest.raises(ValueError):
        swap_direction("Lanes")
