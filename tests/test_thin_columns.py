"""Each config's edge schema gives the columns its config lists gave.

The build used to read these from the config lists non_dir_columns,
dir_columns and dir_toll_columns; it now reads them from the config's
edge schemas (time periods + the region's edge_columns.yaml, see
schemas/edge_family.py):

  thinning     compares the thin_compare columns, swaps the directional
               ones, and carries intermediate_keep_columns + the directional
               columns through the merge
  links        reverse the directional columns
  projects     set the directional columns of ProjectRoutes
  tolls        the toll columns of Edges

For every config in configs/ (while they still have the lists), each of
these equals what the lists gave.
"""

from pathlib import Path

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
WITH_LISTS = [d for d in CONFIG_DIRS if "dir_columns" in yaml.safe_load((d / "config.yaml").read_text())]


def setup(configs_dir):
    """The config's lists and its edge schemas (from its time_periods and
    edge_columns.yaml; some older configs do not load as a whole)."""
    from types import SimpleNamespace

    lists = yaml.safe_load((configs_dir / "config.yaml").read_text())
    edge_columns = configs_dir / "edge_columns.yaml"
    config = SimpleNamespace(
        time_periods=lists["time_periods"],
        edge_columns_file=str(edge_columns) if edge_columns.exists() else None,
    )
    return lists, edge_schemas_for(config)


@pytest.mark.parametrize("configs_dir", WITH_LISTS, ids=lambda p: p.name)
def test_directional_columns_are_the_listed_ones(configs_dir):
    lists, schemas = setup(configs_dir)
    assert set(directional_pairs(schemas.ScenarioEdges)) == set(lists["dir_columns"] + lists["dir_toll_columns"])
    assert set(directional_pairs(schemas.HOVFlaggedEdges)) == set(lists["dir_columns"] + lists["dir_toll_columns"])
    assert set(columns_with(schemas.Edges, "toll")) == set(lists["dir_toll_columns"])
    assert set(directional_pairs(schemas.ProjectRoutes)) == set(lists["dir_columns"])


@pytest.mark.parametrize("configs_dir", WITH_LISTS, ids=lambda p: p.name)
def test_thinning_compares_the_listed_columns(configs_dir):
    lists, schemas = setup(configs_dir)
    directional = set(lists["dir_columns"] + lists["dir_toll_columns"])
    carried = set(lists["intermediate_keep_columns"]) | directional
    # carried through the merge: intermediate_keep_columns + directional columns
    assert set(lists["intermediate_keep_columns"]) | set(directional_pairs(schemas.ScenarioEdges)) == carried
    # compared: among the carried columns, the ones the lists compared
    compared = set(lists["non_dir_columns"]) | directional
    assert set(thin_compare_columns(schemas.ScenarioEdges)) & carried == compared & carried


@pytest.mark.parametrize("configs_dir", WITH_LISTS, ids=lambda p: p.name)
def test_listed_columns_are_declared(configs_dir):
    """The lists' columns no longer keep columns by name: the schemas must
    declare every one (edges, or project routes for dir_columns)."""
    lists, schemas = setup(configs_dir)
    edge_columns = set(schemas.ScenarioEdges.to_schema().columns)
    for setting in ("dir_columns", "dir_toll_columns", "non_dir_columns"):
        assert set(lists[setting]) <= edge_columns, setting
    assert set(lists["dir_columns"]) <= set(schemas.ProjectRoutes.to_schema().columns)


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
