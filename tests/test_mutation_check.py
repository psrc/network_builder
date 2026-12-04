"""debug_mutation_check: the runner reports stages that change their inputs."""

import logging
from types import SimpleNamespace

import pandas as pd
import pytest

gpd = pytest.importorskip("geopandas")
from shapely.geometry import Point  # noqa: E402

from network_builder.pipeline import BuildContext, Pipeline, Stage  # noqa: E402


class Edit(Stage):
    def __init__(self, name, edit, requires=("edges",), produces=()):
        self.name = name
        self.requires = dict.fromkeys(requires)
        self.produces = dict.fromkeys(produces)
        self._edit = edit

    def run(self, ctx, period_state=None):
        self._edit(ctx)


class Set(Stage):
    name = "00_set"
    produces = {"edges": None, "hov_tables": None}

    def run(self, ctx, period_state=None):
        ctx.edges = gpd.GeoDataFrame(
            {"id": [1, 2], "lanes": [1.0, 2.0]}, geometry=[Point(0, 0), Point(1, 1)], crs=2285
        )
        ctx.hov_tables = {"hov_edges": pd.DataFrame({"x": [1]})}


def run(*stages, check=True):
    ctx = BuildContext(
        config=SimpleNamespace(time_periods=[], schema_validation="off", debug_mutation_check=check),
        logger=logging.getLogger("test_mutation_check"),
    )
    pipeline = Pipeline([Set(), *stages], [])
    pipeline.run(ctx)
    return getattr(pipeline, "mutations", [])


def test_changes_are_reported_by_stage_table_and_kind(caplog):
    def edit(ctx):
        ctx.edges["new"] = 1
        ctx.edges.loc[0, "lanes"] = 5.0
        ctx.edges.drop(columns=["id"], inplace=True)

    with caplog.at_level(logging.WARNING, logger="test_mutation_check"):
        found = run(Edit("01_edit", edit))
    (stage, table, changes), = found
    assert (stage, table) == ("01_edit", "edges")
    assert "columns added: new" in changes and "columns removed: id" in changes
    assert "values changed: lanes (1 rows)" in changes
    assert "Mutation: stage 01_edit changed its input edges" in caplog.text


def test_crs_index_and_geometry_changes_reported():
    def edit(ctx):
        ctx.edges.crs = 4326
        ctx.edges.index = [5, 6]
        ctx.edges.loc[5, "geometry"] = Point(9, 9)

    (_, _, changes), = run(Edit("01_edit", edit))
    assert "index changed" in changes
    assert "values changed: geometry (1 rows)" in changes
    assert any(c.startswith("crs ") for c in changes)


def test_replacing_attribute_is_not_a_mutation():
    def edit(ctx):
        ctx.edges = ctx.edges.assign(new=1)

    assert run(Edit("01_new", edit, produces=["edges"])) == []


def test_dict_table_replaced_or_changed():
    def replace(ctx):
        ctx.hov_tables["hov_edges"] = pd.DataFrame({"x": [2]})

    def change(ctx):
        ctx.hov_tables["hov_edges"].loc[0, "x"] = 3

    found = run(Edit("01_r", replace, requires=["hov_tables"]),
                Edit("02_c", change, requires=["hov_tables"]))
    assert found[0] == ("01_r", "hov_tables", ["tables replaced: hov_tables.hov_edges"])
    assert found[1][:2] == ("02_c", "hov_tables.hov_edges")


def test_off_by_default():
    def edit(ctx):
        ctx.edges["new"] = 1

    assert run(Edit("01_edit", edit), check=False) == []


def test_pool_globals_are_not_set_in_the_parent_process():
    pytest.importorskip("rasterstats")
    import network_builder.core.bike_network_parallel as bike
    import network_builder.core.transit_segments_parallel as transit

    for name in ("global_edges", "global_transit_lines", "global_transit_points"):
        assert not hasattr(transit, name)
    for name in ("global_model_links", "global_elev_dict", "global_config"):
        assert not hasattr(bike, name)
