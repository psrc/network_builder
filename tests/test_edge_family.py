"""make_edge_schemas: the edge schemas built from time periods and a region's
extra columns (schemas/edge_family.py)."""

from types import SimpleNamespace

import pytest

pytest.importorskip("geopandas")

import network_builder.schemas as S  # noqa: E402
from network_builder.schemas.edge_family import read_edge_columns  # noqa: E402

LANES = ["LanesGP", "LanesHOV"]
TOLLS = ["tollSOV", "tollHOV2", "tollHOV3", "tollTrkLt", "tollTrkMed", "tollTrkHvy"]


def period_columns(periods):
    return {f"{d}{kind}{p}" for kind in LANES + TOLLS for d in ("IJ", "JI") for p in periods}


def columns(model):
    return model.to_schema().columns


def test_five_periods():
    periods = ["AM", "MD", "PM", "EV", "NI"]
    family = S.make_edge_schemas(periods)
    expected = period_columns(periods)
    assert len(expected) == 80
    shared = set(columns(S.EdgeColumns))
    assert set(columns(family.Edges)) == shared | expected
    lanes = columns(family.Edges)["JILanesHOVEV"]
    assert lanes.metadata == {"directional": True, "thin_compare": True, "stop_on_failure": True}
    assert lanes.description == "JI HOV lanes - EV" and not lanes.nullable
    toll = columns(family.Edges)["IJtollTrkMedNI"]
    assert toll.metadata == {"directional": True, "thin_compare": True, "toll": True}
    assert toll.description == "IJ toll truck medium - NI"
    assert len(S.columns_with(family.Edges, "toll")) == 60
    # the default family is the five periods with no region columns
    assert family is S.make_edge_schemas() and S.Edges is family.Edges


def test_am_and_pm_only():
    family = S.make_edge_schemas(["AM", "PM"])
    assert set(columns(family.Edges)) == set(columns(S.EdgeColumns)) | period_columns(["AM", "PM"])
    assert not [c for c in columns(family.HOVEdges) if c.endswith(("MD", "EV", "NI"))]
    assert set(columns(family.ProjectRoutes)) >= {"IJLanesGPAM", "JILanesHOVPM"}
    assert "IJLanesGPMD" not in columns(family.ProjectRoutes)
    assert "IJtollSOVAM" not in columns(family.ProjectRoutes)  # projects set no tolls
    pairs = S.directional_pairs(family.ScenarioEdges)
    assert pairs["IJtollHOV3PM"] == "JItollHOV3PM" and len(pairs) == 2 * 2 * 8 + 10


def test_chain_adds_each_stages_columns():
    family = S.make_edge_schemas(["AM"])
    assert [m.__name__ for m in family.HOVEdges.__mro__[:5]] == [
        "HOVEdges", "HOVFlaggedEdges", "ThinnedEdges", "ScenarioEdges", "Edges"
    ]
    assert columns(family.ScenarioEdges)["PSRCEdgeID"].unique
    assert not columns(family.Edges)["PSRCEdgeID"].unique
    assert {"InServiceDate", "ActiveLink"} <= set(columns(family.TransRefEdges))
    assert issubclass(family.ProjectRoutes, S.ProjectRouteColumns)


def test_region_columns():
    extra = {
        "IJBikeType": {"dtype": "int", "directional": True, "thin_compare": True},
        "JIBikeType": {"dtype": "int", "directional": True, "thin_compare": True},
        "Channelization": {"dtype": "float", "ge": 0, "thin_compare": True, "required": False},
    }
    family = S.make_edge_schemas(["AM"], extra)
    assert columns(family.ThinnedEdges)["IJBikeType"].required
    assert not columns(family.ThinnedEdges)["Channelization"].required
    assert "Channelization" in S.thin_compare_columns(family.ScenarioEdges)
    assert "JIBikeType" in columns(family.ProjectRoutes)  # directional, not a toll
    assert family is S.make_edge_schemas(["AM"], dict(extra))  # cached


@pytest.mark.parametrize(
    "extra, message",
    [
        ({"X": {"dtype": "decimal"}}, "dtype must be one of"),
        ({"X": {"dtype": "int", "directonal": True}}, "unknown setting"),
        ({"Modes": {"dtype": "str"}}, "already edge columns"),
        ({"IJLanesGPAM": {"dtype": "float"}}, "already edge columns"),
        ({"IJOnly": {"dtype": "int", "directional": True}}, "without a partner"),
    ],
)
def test_bad_region_columns_are_refused(extra, message):
    with pytest.raises(ValueError, match=message):
        family = S.make_edge_schemas(["AM"], extra)
        S.directional_pairs(family.ScenarioEdges)


def test_for_config_swaps_only_the_default_classes(tmp_path):
    path = tmp_path / "edge_columns.yaml"
    path.write_text("IJBikeType: {dtype: int, directional: true}\nJIBikeType: {dtype: int, directional: true}\n")
    config = SimpleNamespace(time_periods=["AM", "PM"], edge_columns_file=str(path))
    swapped = S.for_config(S.ThinnedEdges, config)
    assert swapped.__name__ == "ThinnedEdges" and swapped is not S.ThinnedEdges
    assert "IJBikeType" in columns(swapped) and "IJLanesGPMD" not in columns(swapped)
    assert S.for_config(S.ThinnedJunctions, config) is S.ThinnedJunctions
    assert S.for_config(S.ThinnedEdges, None) is S.ThinnedEdges
    assert read_edge_columns(None) == {}


def test_load_config_finds_the_region_file(tmp_path):
    import shutil

    from network_builder.cli.run import load_config

    configs = tmp_path / "configs"
    shutil.copytree("tests/fixtures/small_network/configs", configs)
    assert load_config(configs).edge_columns_file == str((configs / "edge_columns.yaml").resolve())
    (configs / "edge_columns.yaml").rename(configs / "region.yaml")
    assert load_config(configs).edge_columns_file is None
    text = (configs / "config.yaml").read_text()
    (configs / "config.yaml").write_text(text + "\nedge_columns_file: region.yaml\n")
    assert load_config(configs).edge_columns_file == str((configs / "region.yaml").resolve())
