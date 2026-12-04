"""Thinning takes its columns from the edge schema's metadata.

ThinNetwork compares the columns marked thin_compare and swaps the ones
marked directional; BuildScenarioLinks swaps the directional ones on
reversed walk links. These used to be the config lists non_dir_columns,
dir_columns and dir_toll_columns. The tests below check, for every config
in configs/, that the schema gives the same columns as the lists, among
the columns the edges carry into thinning (intermediate_keep_columns +
dir_columns + dir_toll_columns): a listed column the edges do not carry
was never compared.
"""

from pathlib import Path

import pytest
import yaml

pytest.importorskip("geopandas")

from network_builder.schemas import (  # noqa: E402
    HOVFlaggedEdges,
    ScenarioEdges,
    directional_pairs,
    thin_compare_columns,
)
from network_builder.schemas.validate import swap_direction  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CONFIGS = sorted(ROOT.glob("configs/*/config.yaml")) + [
    ROOT / "tests" / "fixtures" / "small_network" / "configs" / "config.yaml"
]


def lists(path):
    config = yaml.safe_load(path.read_text())
    directional = set(config["dir_columns"] + config["dir_toll_columns"])
    compared = set(config["non_dir_columns"]) | directional
    carried = set(config["intermediate_keep_columns"]) | directional
    return compared, directional, carried


@pytest.mark.parametrize("path", CONFIGS, ids=lambda p: p.parent.name)
def test_schema_compares_the_columns_the_config_listed(path):
    compared, _, carried = lists(path)
    from_schema = set(thin_compare_columns(ScenarioEdges)) & carried
    assert from_schema == compared & carried


@pytest.mark.parametrize("path", CONFIGS, ids=lambda p: p.parent.name)
def test_schema_swaps_the_columns_the_config_listed(path):
    _, directional, carried = lists(path)
    from_schema = set(directional_pairs(ScenarioEdges)) & carried
    assert from_schema == directional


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
