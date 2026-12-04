"""Tests for the pipeline runner, using fake stages and a dummy context.

Needs neither Emme nor input data.
"""

import subprocess
import sys
from types import SimpleNamespace

import pytest

from network_builder.pipeline import BuildContext, PeriodState, Pipeline, Stage, StageError


class Recorder(Stage):
    """Fake stage: records that it ran and sets its produces to a marker."""

    def __init__(self, name, scope="run", requires=(), produces=(), when=None, calls=None):
        self.name = name
        self.scope = scope
        # {attribute: schema}; a list means no schemas
        self.requires = requires if isinstance(requires, dict) else dict.fromkeys(requires)
        self.produces = produces if isinstance(produces, dict) else dict.fromkeys(produces)
        self._when = when
        self.calls = calls if calls is not None else []

    def enabled(self, ctx, period=None):
        return True if self._when is None else self._when(ctx, period)

    def run(self, ctx, period_state=None):
        period = period_state.time_period if period_state is not None else None
        self.calls.append((self.name, period))
        for name in self.produces:
            target = period_state if period_state is not None and hasattr(PeriodState, name) else ctx
            setattr(target, name, f"{self.name}:{name}")


def make_ctx(periods=("AM", "MD")):
    return BuildContext(config=SimpleNamespace(time_periods=list(periods)))


def test_runs_run_stages_then_period_stages_per_period_in_order():
    calls = []
    run_stages = [
        Recorder("01_a", produces=["edges"], calls=calls),
        Recorder("02_b", requires=["edges"], produces=["junctions"], calls=calls),
    ]
    period_stages = [
        Recorder("10_x", "period", requires=["edges"], produces=["model_links"], calls=calls),
        Recorder("11_y", "period", requires=["model_links", "junctions"], calls=calls),
    ]
    ctx = Pipeline(run_stages, period_stages).run(make_ctx())

    assert calls == [
        ("01_a", None),
        ("02_b", None),
        ("10_x", "AM"),
        ("11_y", "AM"),
        ("10_x", "MD"),
        ("11_y", "MD"),
    ]
    assert list(ctx.periods) == ["AM", "MD"]
    assert ctx.periods["MD"].model_links == "10_x:model_links"
    assert ctx.periods["AM"].time_period == "AM"


def test_disabled_stages_are_skipped():
    calls = []
    run_stages = [
        Recorder("01_on", calls=calls),
        Recorder("02_off", when=lambda ctx, period: False, calls=calls),
    ]
    period_stages = [
        Recorder("10_am_only", "period", when=lambda ctx, period: period == "AM", calls=calls),
        Recorder("11_always", "period", calls=calls),
    ]
    Pipeline(run_stages, period_stages).run(make_ctx(("AM", "MD", "PM")))

    assert calls == [
        ("01_on", None),
        ("10_am_only", "AM"),
        ("11_always", "AM"),
        ("11_always", "MD"),
        ("11_always", "PM"),
    ]


def test_skipped_stage_does_not_check_requires():
    stage = Recorder("01_off", requires=["edges"], when=lambda ctx, period: False)
    Pipeline([stage], []).run(make_ctx())  # edges is None, but the stage is off


def test_missing_requirement_names_stage_and_attribute():
    calls = []
    pipeline = Pipeline([Recorder("03_thin", requires=["edges"], calls=calls)], [])
    with pytest.raises(StageError, match=r"03_thin.*'edges'"):
        pipeline.run(make_ctx())
    assert calls == []  # the stage did not run


def test_missing_period_requirement_names_period():
    pipeline = Pipeline([], [Recorder("12_links", "period", requires=["model_links"])])
    with pytest.raises(StageError, match=r"12_links \[AM\].*'model_links'"):
        pipeline.run(make_ctx())


def test_stage_that_does_not_set_its_produces_fails():
    class Forgetful(Recorder):
        def run(self, ctx, period_state=None):
            pass  # declares "turns" but never sets it

    pipeline = Pipeline([Forgetful("04_turns", produces=["turns"])], [])
    with pytest.raises(StageError, match=r"04_turns.*produce 'turns'"):
        pipeline.run(make_ctx())


def test_unknown_attribute_is_an_error():
    pipeline = Pipeline([Recorder("05_typo", requires=["edgez"])], [])
    with pytest.raises(StageError, match="unknown attribute 'edgez'"):
        pipeline.run(make_ctx())


def test_on_stage_complete_called_after_each_stage_that_ran():
    seen = []

    class Hooked(Pipeline):
        def on_stage_complete(self, stage, ctx, period_state):
            seen.append((stage.name, period_state.time_period if period_state else None))

    run_stages = [Recorder("01_a"), Recorder("02_off", when=lambda ctx, period: False)]
    period_stages = [Recorder("10_x", "period")]
    Hooked(run_stages, period_stages).run(make_ctx())

    assert seen == [("01_a", None), ("10_x", "AM"), ("10_x", "MD")]


def test_describe_lists_stages_in_order():
    pipeline = Pipeline(
        [Recorder("01_a", produces=["edges"])],
        [Recorder("10_x", "period", requires=["edges"], produces=["model_links"])],
    )
    assert pipeline.describe() == [
        {"name": "01_a", "scope": "run", "requires": [], "produces": ["edges"]},
        {"name": "10_x", "scope": "period", "requires": ["edges"], "produces": ["model_links"]},
    ]


def test_wrong_scope_and_duplicate_names_rejected():
    with pytest.raises(ValueError, match="scope"):
        Pipeline([Recorder("10_x", "period")], [])
    with pytest.raises(ValueError, match="duplicate"):
        Pipeline([Recorder("01_a"), Recorder("01_a")], [])


def test_pipeline_core_does_not_import_emme():
    # Fresh interpreter: other test modules may have imported Emme already.
    code = (
        "import sys; import network_builder.pipeline; "
        "from network_builder.pipeline import Pipeline, Stage, BuildContext; "
        "assert 'inro' not in sys.modules, 'inro imported'"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_stages_and_cli_do_not_import_emme():
    # Only the Emme stages import inro, when they run.
    code = (
        "import sys; import network_builder.cli.run; "
        "from network_builder.pipeline import RUN_STAGES, PERIOD_STAGES; "
        "import network_builder.steps.outputs; "
        "assert 'inro' not in sys.modules, 'inro imported'"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_schema_validation_setting_accepts_yaml_off():
    import yaml

    from network_builder.utils.validate_settings import ValidateSettings

    value = yaml.safe_load("schema_validation: off")["schema_validation"]
    assert value is False  # what YAML gives for a bare off
    field = ValidateSettings.model_fields["schema_validation"]
    assert field.default == "error"
    assert ValidateSettings._yaml_off(value) == "off"
