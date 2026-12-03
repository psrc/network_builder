"""Base class for pipeline stages.

The concrete stages, which wrap the step functions in network_builder.steps,
are in stages.py. They are kept apart so that this module and the runner can
be imported without Emme.
"""

from __future__ import annotations


class Stage:
    """One step of the build.

    name      stable, numbered id, e.g. "03_thin_network"
    scope     "run" (once per build) or "period" (once per time period)
    requires  context / PeriodState attribute names that must be set before
              the stage runs
    produces  attribute names the stage must set
    """

    name: str = ""
    scope: str = "run"
    requires: list[str] = []
    produces: list[str] = []

    def enabled(self, ctx, period=None) -> bool:
        """Whether the stage runs for this build (and period)."""
        return True

    def run(self, ctx, period_state=None) -> None:
        """Read inputs from ctx/period_state, call the step, assign results."""
        raise NotImplementedError

    def __repr__(self) -> str:
        return f"<Stage {self.name} ({self.scope})>"
