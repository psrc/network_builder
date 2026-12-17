"""Tests for the schema package: the inheritance chain and validate_table."""

import logging

import pytest

gpd = pytest.importorskip("geopandas")
from shapely.geometry import Point  # noqa: E402

import pandera.errors as pa_errors  # noqa: E402

from network_builder import schemas as S  # noqa: E402


def added(child, parent):
    return [c for c in S.schema_columns(child) if c not in S.schema_columns(parent)]


def test_each_edge_schema_adds_only_its_stage_columns():
    assert added(S.ScenarioEdges, S.Edges) == ["projRteID"]
    assert added(S.ThinnedEdges, S.ScenarioEdges) == ["NewINode", "NewJNode"]
    assert added(S.HOVFlaggedEdges, S.ThinnedEdges) == ["is_hov", "is_managed"]
    assert added(S.HOVEdges, S.HOVFlaggedEdges) == []
    assert added(S.ThinnedJunctions, S.Junctions) == ["ScenarioNodeID"]


def test_link_family():
    assert added(S.WeightedLinks, S.ModelLinks) == ["weight"]
    final = S.schema_columns(S.FinalLinks)
    assert "link_id" in final and "id" not in final and "upslp" in final


def test_schema_columns_includes_inherited_fields_and_geometry():
    cols = S.schema_columns(S.ThinnedEdges)
    assert {"PSRCEdgeID", "projRteID", "NewINode", "geometry"} <= set(cols)


def test_metadata_kept():
    directional = S.columns_with(S.Edges, "directional")
    assert "IJLanesGPAM" in directional and "PSRCEdgeID" not in directional
    assert "FacilityType" in S.columns_with(S.Edges, "thin_compare")


def junctions(ids):
    return gpd.GeoDataFrame(
        {
            "PSRCjunctID": [1.0, 2.0],
            "JunctionType": [0.0, 10.0],
            "EMME2nodeID": [None, 5.0],
            "P_RStalls": [None, None],
            "Processing": [None, None],
            "Modes": ["ashi", "ashi"],
            "ScenarioNodeID": ids,
        },
        geometry=[Point(0, 0), Point(1, 1)],
    )


def test_validate_table_valid_returns_none(tmp_path):
    df = junctions([10.0, 11.0])
    assert S.validate_table(S.ThinnedJunctions, df, "x", "warn", None, tmp_path) is None
    assert not list(tmp_path.iterdir())


def test_warn_logs_writes_failures_and_leaves_df_unchanged(tmp_path, caplog):
    df = junctions([10.0, 10.0])  # duplicate ScenarioNodeID
    before = df.copy()
    logger = logging.getLogger("test_schemas")
    with caplog.at_level(logging.WARNING, logger="test_schemas"):
        failures = S.validate_table(
            S.ThinnedJunctions, df, "03_thin__junctions", "warn", logger, tmp_path
        )
    assert failures is not None and len(failures) == 2
    assert (tmp_path / "03_thin__junctions.csv").exists()
    assert len(caplog.records) == 1  # one line per failing check
    assert "ScenarioNodeID field_uniqueness failed for 2 row(s)" in caplog.text
    assert df.equals(before) and df.ScenarioNodeID.dtype == "float64"  # not coerced


def test_missing_columns_logged_by_name(tmp_path, caplog):
    df = junctions([10.0, 11.0]).drop(columns=["JunctionType", "P_RStalls"])
    logger = logging.getLogger("test_schemas")
    with caplog.at_level(logging.WARNING, logger="test_schemas"):
        S.validate_table(S.ThinnedJunctions, df, "x", "warn", logger, tmp_path)
    assert "2 missing column(s): JunctionType, P_RStalls" in caplog.text


def test_error_raises_and_off_skips(tmp_path):
    df = junctions([10.0, 10.0])
    with pytest.raises(pa_errors.SchemaErrors):
        S.validate_table(S.ThinnedJunctions, df, "x", "error", None, tmp_path)
    assert S.validate_table(S.ThinnedJunctions, df, "y", "off", None, tmp_path) is None
    with pytest.raises(ValueError):
        S.validate_table(S.ThinnedJunctions, df, "z", "loud", None, tmp_path)


def test_lane_counts_stop_the_build_and_are_reported_by_edge_id(caplog):
    assert "IJLanesHOVMD" in S.columns_with(S.Edges, "stop_on_failure")
    assert "IJSpeedLimit" not in S.columns_with(S.Edges, "stop_on_failure")
    assert S.columns_with(S.Edges, "key") == ["PSRCEdgeID"]

    from pandera.pandas import DataFrameModel, Field
    from pandera.typing import Series

    class Lanes(DataFrameModel):
        PSRCEdgeID: Series[int] = Field(metadata={"key": True})
        IJLanesHOVMD: Series[float] = Field(ge=0, metadata={"stop_on_failure": True})
        Other: Series[float] = Field(ge=0)

    df = gpd.pd.DataFrame(
        {"PSRCEdgeID": [13537.0, 2.0], "IJLanesHOVMD": [-1.0, 1.0], "Other": [-5.0, 0.0]}
    )
    logger = logging.getLogger("test_schemas")
    with caplog.at_level(logging.WARNING, logger="test_schemas"):
        with pytest.raises(S.DataError, match="1 value"):
            S.validate_table(Lanes, df, "00_inputs__edges", "warn", logger)
    assert "Data error in 00_inputs__edges: PSRCEdgeID 13537: IJLanesHOVMD = -1.0" in caplog.text
    assert "Other greater_than_or_equal_to(0) failed for 1 row(s)" in caplog.text  # warning only
    # off still means no validation at all
    assert S.validate_table(Lanes, df, "x", "off", logger) is None


def test_thinning_keeps_what_intermediate_keep_columns_kept():
    """Thinning carries the ScenarioEdges columns; the non-directional ones
    are what the removed config list intermediate_keep_columns named."""
    from network_builder.cli.run import load_config

    edges = S.schemas_for(load_config("configs/hotspur_2050_asim_frozen")).ScenarioEdges
    columns = edges.to_schema().columns
    assert all(c.required for c in columns.values())
    assert set(columns) - set(S.directional_pairs(edges)) == {
        "PSRCEdgeID", "FacilityType", "NewFacilityType", "LinkType", "Modes", "INode", "JNode",
        "Oneway", "CountID", "CountyID", "CorridorID", "FGTS", "geometry", "projRteID", "Processing",
        "StateRoute",  # added 2026-12-17
    }


def test_links_and_nodes_have_what_the_removed_lists_named():
    """The link and node columns, in order, are what the removed config
    lists emme_link_columns + additional_keep_columns and
    emme_node_columns named (+ the link id and optional Channelization)."""
    emme = ["direction", "i", "j", "length", "modes", "type", "lanes", "vdf", "ul1", "ul2", "ul3",
            "toll1", "toll2", "toll3", "trkc1", "trkc2", "trkc3", "ttf"]
    kept = ["geometry", "PSRCEdgeID", "FacilityType", "Processing", "projRteID", "CountID",
            "CountyID", "CorridorID", "StateRoute", "FGTS", "is_managed", "bkfac"]  # + StateRoute (2026-12-17)
    assert S.columns_with(S.ModelLinks, "emme") == emme
    assert S.schema_columns(S.ModelLinks) == ["id"] + emme + kept + ["Channelization"]
    assert S.schema_columns(S.ModelNodes) == [  # + JunctionType (2026-12-17)
        "is_zone", "i", "JunctionType", "Processing", "P_RStalls", "PSRCjunctID", "lr_walk", "hdwfr", "wait", "invt", "geometry",
    ]


@pytest.mark.parametrize("setting", [
    "dir_columns", "intermediate_keep_columns", "emme_link_columns", "additional_keep_columns", "emme_node_columns",
    "extra_attributes", "toll_columns", "project_columns", "project_update_columns",
])
def test_removed_column_lists_are_refused(tmp_path, setting):
    import shutil

    import yaml

    from network_builder.cli.run import load_config

    configs = tmp_path / "configs"
    shutil.copytree("tests/fixtures/small_network/configs", configs)
    path = configs / "config.yaml"
    path.write_text(yaml.safe_dump({**yaml.safe_load(path.read_text()), setting: ["PSRCEdgeID"]}))
    with pytest.raises(Exception, match=f"{setting} are no longer used"):
        load_config(configs)


def test_trim_to_schema_keeps_declared_columns_in_df_order():
    df = junctions([10.0, 11.0])
    df["EditNotes"] = ["a", "b"]
    df = df[["EditNotes", "ScenarioNodeID", "PSRCjunctID", "JunctionType", "EMME2nodeID",
             "P_RStalls", "Processing", "Modes", "geometry"]]
    trimmed = S.trim_to_schema(S.ThinnedJunctions, df)
    assert list(trimmed.columns) == list(df.columns[1:])  # order kept, EditNotes gone
    assert trimmed.index.equals(df.index)
    assert isinstance(trimmed, gpd.GeoDataFrame)
    assert S.trim_to_schema(S.ThinnedJunctions, trimmed) is trimmed  # nothing to drop


def test_project_columns_are_what_the_config_named():
    """The removed config settings project_columns and
    project_update_columns named these; they are now ProjectRoutes columns
    flagged applied_to_edges and latest_project_wins (with every
    directional attribute; Modes, FacilityType and Change_Type became
    latest_project_wins later)."""
    routes = S.ProjectRoutes
    directional = S.columns_with(routes, "directional")
    applied = S.columns_with(routes, "applied_to_edges")
    latest = S.columns_with(routes, "latest_project_wins")
    assert len(directional) == 32
    assert set(applied) - set(directional) == {"projRteID", "Change_Type", "Modes", "FacilityType", "Oneway", "InServiceDate"}
    # projRteID and InServiceDate are the latest project's; the attributes
    # (Oneway, Modes, FacilityType, Change_Type) the latest that is not -1.
    assert set(latest) - set(directional) == {"Oneway", "Modes", "FacilityType", "Change_Type"}
    assert set(directional) <= set(applied) & set(latest)


def test_emme_extra_attributes_are_what_the_config_named():
    """The removed config setting extra_attributes named these (in another
    order); they are now the schema columns flagged emme_extra."""
    extra = S.emme_extra_attributes(S.load_schemas())
    assert extra == {
        "LINK": ["toll1", "toll2", "toll3", "trkc1", "trkc2", "trkc3", "ttf", "PSRCEdgeID", "FacilityType",
                 "CountID", "CountyID", "CorridorID", "StateRoute", "FGTS", "is_managed", "bkfac", "upslp"],
        "NODE": ["JunctionType", "lr_walk", "hdwfr", "wait", "invt"],  # + StateRoute, JunctionType (2026-12-17)
        "TRANSIT_LINE": ["frequent", "TransitType"],
    }
    pierce = S.emme_extra_attributes(S.load_schemas("configs/Pierce_config/schemas.py"))
    assert set(pierce["LINK"]) == set(extra["LINK"]) - {"PSRCEdgeID", "StateRoute"} | {"Channelization"}
    assert pierce["TRANSIT_LINE"] == ["TransitType"]


def test_optional_channelization_validated_when_present_and_kept():
    from pandera.pandas import Field  # noqa: F401

    pierce = S.load_schemas("configs/Pierce_config/schemas.py")
    assert "Channelization" in S.schema_columns(pierce.ThinnedEdges)  # so trim keeps it
    assert not pierce.ThinnedEdges.to_schema().columns["Channelization"].required
    assert "Channelization" not in S.schema_columns(S.ThinnedEdges)  # not a shared column
    assert "Channelization" in S.schema_columns(S.FinalLinks)
    links = S.ModelLinks.to_schema().columns["Channelization"]
    assert not links.required and links.nullable  # weave links have none
