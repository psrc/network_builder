"""Static checks on the default stage lists (no data, no build).

Importing the concrete stages imports the Emme modules, so these tests are
skipped where Emme is not installed.
"""

from dataclasses import fields

import pytest

pytest.importorskip("geopandas")  # must load before inro on Windows
pytest.importorskip("inro")

from network_builder.pipeline import (  # noqa: E402
    PERIOD_STAGES,
    RUN_STAGES,
    BuildContext,
    PeriodState,
    default_pipeline,
)

CONTEXT_FIELDS = {f.name for f in fields(BuildContext)}
PERIOD_FIELDS = {f.name for f in fields(PeriodState)}
# Set by build_context before the pipeline runs.
SERVICES = {"config", "tables_config", "file_system", "logger", "network_data", "crs"}


def test_stage_names_are_numbered_and_in_order():
    names = [s.name for s in RUN_STAGES + PERIOD_STAGES]
    numbers = [int(n.split("_", 1)[0]) for n in names]
    assert numbers == sorted(numbers)
    assert len(set(names)) == len(names)


def test_scopes():
    assert all(s.scope == "run" for s in RUN_STAGES)
    assert all(s.scope == "period" for s in PERIOD_STAGES)


def test_run_stages_only_use_context_attributes():
    for stage in RUN_STAGES:
        for name in list(stage.requires) + list(stage.produces):
            assert name in CONTEXT_FIELDS, f"{stage.name}: unknown attribute {name}"


def test_period_stages_use_known_attributes():
    for stage in PERIOD_STAGES:
        for name in list(stage.requires) + list(stage.produces):
            assert name in CONTEXT_FIELDS | PERIOD_FIELDS, f"{stage.name}: unknown attribute {name}"


def test_every_requirement_is_a_service_or_produced_earlier():
    available = set(SERVICES)
    for stage in RUN_STAGES + PERIOD_STAGES:
        missing = [n for n in stage.requires if n not in available]
        assert not missing, f"{stage.name} requires {missing} before any stage produces them"
        available.update(stage.produces)


def test_declared_schemas_are_dataframe_models_or_none():
    from pandera.api.dataframe.model import DataFrameModel

    for stage in RUN_STAGES + PERIOD_STAGES:
        for name, schema in {**stage.requires, **stage.produces}.items():
            assert schema is None or issubclass(schema, DataFrameModel), (stage.name, name)


def test_default_pipeline_describe_matches_lists():
    described = [d["name"] for d in default_pipeline().describe()]
    assert described == [s.name for s in RUN_STAGES + PERIOD_STAGES]
