"""Runs pipeline stages in order over a BuildContext."""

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
                "requires": list(s.requires),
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

        self.on_stage_complete(stage, ctx, period_state)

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
