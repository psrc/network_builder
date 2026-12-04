"""Base class for pipeline stages.

The concrete stages, which wrap the step functions in network_builder.steps,
are in stages.py. They are kept apart so that this module and the runner can
be imported without Emme.
"""

from __future__ import annotations


class BuildError(RuntimeError):
    """A step found a problem that stops the build (exit code 1)."""


class Stage:
    """One step of the build.

    name      stable, numbered id, e.g. "03_thin_network"
    scope     "run" (once per build) or "period" (once per time period)
    requires  {attribute: schema} for the context / PeriodState attributes
              that must be set before the stage runs
    produces  {attribute: schema} for the attributes the stage must set

    A schema is a pandera DataFrameModel the table is validated against, or
    None for attributes that are not a single DataFrame (services,
    emme_project, the hov_tables dict, ...). Dicts of tables are validated
    per key with schemas.KEYED_SCHEMAS.

    always_run  True for stages a resumed run (--start-at) never skips:
                the output writers, the Emme bank and loading, and stages
                that set up folders or check inputs. They run from what is
                in the context; their tables are never loaded.
    """

    name: str = ""
    scope: str = "run"
    requires: dict[str, type | None] = {}
    produces: dict[str, type | None] = {}
    always_run: bool = False

    def enabled(self, ctx, period=None) -> bool:
        """Whether the stage runs for this build (and period)."""
        return True

    def tables_of(self, name, value):
        """{key: table} view of a produced value that holds several tables
        (validated per key with schemas.KEYED_SCHEMAS, trimmed, and saved
        one file per key), or None. Default: the value itself if a dict."""
        return value if isinstance(value, dict) else None

    def with_tables(self, ctx, name, value, tables):
        """value with the tables in tables ({key: table}) put in; value is
        None when the tables were loaded from a checkpoint."""
        merged = dict(value or {})
        merged.update(tables)
        return merged

    def run(self, ctx, period_state=None) -> None:
        """Read inputs from ctx/period_state, call the step, assign results."""
        raise NotImplementedError

    def __repr__(self) -> str:
        return f"<Stage {self.name} ({self.scope})>"
