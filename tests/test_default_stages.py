"""Static checks on the default stage lists (no data, no build).

Importing the concrete stages does not import the Emme modules, so these
tests run without Emme.
"""

from dataclasses import fields

import pytest

pytest.importorskip("geopandas")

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


EMME_STAGES = {"05_create_emme_bank", "25_load_emme_period", "26_export_build_files"}


def _always_on(stage):
    """stage with its own condition (when) forced true."""
    import copy

    stage = copy.copy(stage)
    if hasattr(stage, "when"):
        stage.when = lambda ctx, period=None: True
    return stage


def test_create_emme_network_gates_only_the_emme_stages():
    from types import SimpleNamespace

    # 01/02 depend on update_network_from_projects, not on this flag.
    stages = [
        s for s in RUN_STAGES + PERIOD_STAGES
        if s.name not in ("01_flag_project_edges", "02_filter_in_service_edges")
    ]
    everything = {s.name for s in stages}
    for flag in (True, False):
        ctx = SimpleNamespace(config=SimpleNamespace(create_emme_network=flag))
        enabled = {s.name for s in stages if _always_on(s).enabled(ctx, "AM")}
        assert enabled == (everything if flag else everything - EMME_STAGES)
