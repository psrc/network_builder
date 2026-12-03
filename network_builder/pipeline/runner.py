"""Runs pipeline stages in order over a BuildContext.

After each stage the tables it produces are validated against the schemas
it declares (config.schema_validation: "off", "warn" or "error"). The
first stage to run also has its inputs validated. Validation never
changes the tables.

Then each produced table is trimmed to its schema's columns, plus the
columns named in the config's column lists, whatever schema_validation is:
the schemas list every column later stages use.
"""

from __future__ import annotations

import datetime
from dataclasses import fields

from network_builder.pipeline.context import PeriodState

_PERIOD_FIELDS = {f.name for f in fields(PeriodState)}


class StageError(RuntimeError):
    """A stage's inputs were missing or it did not set its outputs."""


class Pipeline:
    """Run-scope stages in order, then the period stages for each time period."""

    def __init__(self, run_stages, period_stages):
        self.run_stages = list(run_stages)
        self.period_stages = list(period_stages)
        for stage in self.run_stages:
            if stage.scope != "run":
                raise ValueError(f"{stage.name} has scope {stage.scope!r}; expected 'run'")
        for stage in self.period_stages:
            if stage.scope != "period":
                raise ValueError(f"{stage.name} has scope {stage.scope!r}; expected 'period'")
        names = [s.name for s in self.run_stages + self.period_stages]
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            raise ValueError(f"duplicate stage names: {dupes}")

    # ------------------------------------------------------------------ #
    def run(self, ctx):
        """Run every enabled stage. Returns ctx."""
        self._first_stage_ran = False
        for stage in self.run_stages:
            self._run_stage(stage, ctx, None)
        for time_period in ctx.config.time_periods:
            period_state = PeriodState(time_period=time_period)
            ctx.periods[time_period] = period_state
            for stage in self.period_stages:
                self._run_stage(stage, ctx, period_state)
        return ctx

    def on_stage_complete(self, stage, ctx, period_state) -> None:
        """Called after each stage that ran. Does nothing yet (checkpoints later)."""

    def describe(self) -> list[dict]:
        """The ordered stage list with scope, requires and produces."""
        return [
            {
                "name": s.name,
                "scope": s.scope,
                "requires": list(s.requires),  # attribute names
                "produces": list(s.produces),
            }
            for s in self.run_stages + self.period_stages
        ]

    # ------------------------------------------------------------------ #
    def _run_stage(self, stage, ctx, period_state):
        period = period_state.time_period if period_state is not None else None
        label = stage.name if period is None else f"{stage.name} [{period}]"
        logger = ctx.logger

        if not stage.enabled(ctx, period):
            if logger is not None:
                logger.debug("Stage %s skipped", label)
            return

        for name in stage.requires:
            if self._get(stage, name, ctx, period_state) is None:
                raise StageError(
                    f"Stage {label} requires '{name}', but it is not set"
                )

        # Inputs are validated only for the first stage that runs: later
        # stages' inputs were validated as the earlier stages' outputs.
        if not getattr(self, "_first_stage_ran", True):
            self._validate(stage, stage.requires, ctx, period_state)
        self._first_stage_ran = True

        if logger is not None:
            logger.info("Stage %s started", label)
        start = datetime.datetime.now()
        stage.run(ctx, period_state)
        elapsed = datetime.datetime.now() - start

        for name in stage.produces:
            if self._get(stage, name, ctx, period_state) is None:
                raise StageError(
                    f"Stage {label} should produce '{name}', but it is not set"
                )
        if logger is not None:
            logger.info("Stage %s finished in %s", label, elapsed)

        self._validate(stage, stage.produces, ctx, period_state)
        self._trim(stage, ctx, period_state)

        self.on_stage_complete(stage, ctx, period_state)

    def _validate(self, stage, declared, ctx, period_state):
        """Validate the tables in declared ({attribute: schema}) for stage."""
        mode = getattr(ctx.config, "schema_validation", "warn")
        if mode == "off" or not declared:
            return
        tables = []
        for name, schema in declared.items():
            value = self._get(stage, name, ctx, period_state)
            if schema is not None:
                tables.append((name, schema, value))
            elif isinstance(value, dict):
                from network_builder.schemas import KEYED_SCHEMAS

                for key, key_schema in KEYED_SCHEMAS.get(name, {}).items():
                    if value.get(key) is not None:
                        tables.append((f"{name}.{key}", key_schema, value[key]))
        if not tables:
            return

        from network_builder.schemas import validate_table

        prefix = stage.name
        if period_state is not None:
            prefix = f"{stage.name}__{period_state.time_period}"
        failures_dir = None
        if getattr(ctx, "file_system", None) is not None:
            failures_dir = ctx.file_system.log_dir / "schema_failures"
        for label, schema, df in tables:
            validate_table(schema, df, f"{prefix}__{label}", mode, ctx.logger, failures_dir)

    def _trim(self, stage, ctx, period_state):
        """Drop the columns the produced tables' schemas do not declare."""
        from network_builder.schemas import KEYED_SCHEMAS, config_columns, trim_to_schema

        def trim(schema, df):
            return trim_to_schema(schema, df, config_columns(ctx.config, schema))

        for name, schema in stage.produces.items():
            value = self._get(stage, name, ctx, period_state)
            if schema is not None:
                self._set(name, trim(schema, value), ctx, period_state)
            elif isinstance(value, dict) and name in KEYED_SCHEMAS:
                keyed = KEYED_SCHEMAS[name]
                trimmed = {
                    key: trim(keyed[key], df)
                    if key in keyed and df is not None
                    else df
                    for key, df in value.items()
                }
                self._set(name, trimmed, ctx, period_state)

    @staticmethod
    def _set(name, value, ctx, period_state):
        if period_state is not None and name in _PERIOD_FIELDS:
            setattr(period_state, name, value)
        else:
            setattr(ctx, name, value)

    @staticmethod
    def _get(stage, name, ctx, period_state):
        """Look name up on the period state (period stages) or the context."""
        if period_state is not None and name in _PERIOD_FIELDS:
            return getattr(period_state, name)
        if not hasattr(ctx, name):
            raise StageError(
                f"Stage {stage.name} refers to unknown attribute '{name}'"
            )
        return getattr(ctx, name)
