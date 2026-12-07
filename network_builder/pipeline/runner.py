"""Runs pipeline stages in order over a BuildContext.

After each stage the tables it produces are validated against the schemas
it declares (config.schema_validation: "off", "warn" or "error"). The
first stage to run also has its inputs validated. A table that passes is
replaced by the validated copy pandera returns (its dtypes coerced to the
schema's); a table that fails is left as it was.

Then each produced table is trimmed to its schema's columns, plus the
columns named in the config's column lists, whatever schema_validation is:
the schemas list every column later stages use.

With a CheckpointStore, each stage's tables are saved after it completes
(on_stage_complete), and a run can resume at a stage (start_at): the
stages before it are not run; their tables are loaded from the
checkpoints instead and validated like a first stage's inputs. Stages
with always_run (the output writers, the Emme bank and loading) run even
then, from what is in the context.
"""

from __future__ import annotations

import datetime
from dataclasses import fields

import pandas as pd

from network_builder.pipeline.checkpoints import CheckpointError
from network_builder.pipeline.context import PeriodState

_PERIOD_FIELDS = {f.name for f in fields(PeriodState)}


class StageError(RuntimeError):
    """A stage's inputs were missing or it did not set its outputs."""


class Pipeline:
    """Run-scope stages in order, then the period stages for each time period."""

    def __init__(self, run_stages, period_stages, checkpoints=None, save_checkpoints=True):
        self.run_stages = list(run_stages)
        self.period_stages = list(period_stages)
        self.checkpoints = checkpoints  # CheckpointStore or None
        self.save_checkpoints = save_checkpoints and checkpoints is not None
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

    def stage(self, name):
        """The stage called name; ValueError naming the stages if none is."""
        for stage in self.run_stages + self.period_stages:
            if stage.name == name:
                return stage
        names = ", ".join(s.name for s in self.run_stages + self.period_stages)
        raise ValueError(f"Unknown stage {name!r}. Stages: {names}")

    def skipped_stages(self, start_at):
        """(run stages, period stages) a resume at start_at does not run.

        Their tables are loaded from the checkpoints; always_run stages
        among them still run.
        """
        start = self.stage(start_at)
        if start.scope == "run":
            return self.run_stages[: self.run_stages.index(start)], []
        return list(self.run_stages), self.period_stages[: self.period_stages.index(start)]

    # ------------------------------------------------------------------ #
    def run(self, ctx, start_at=None, stop_after=None, periods=None):
        """Run the stages. Returns ctx.

        start_at    resume at this stage (needs checkpoints): the stages
                    before it are loaded, not run (except always_run ones).
                    For a period stage, every run stage is loaded and each
                    period resumes at that stage.
        stop_after  stop after this stage (for a period stage, after it in
                    each period). Checkpoints are still saved.
        periods     run only these time periods (default: all of
                    config.time_periods, in that order).
        """
        all_periods = list(ctx.config.time_periods)
        if periods is None:
            periods = all_periods
        else:
            unknown = [p for p in periods if p not in all_periods]
            if unknown:
                raise ValueError(
                    f"Unknown time period(s) {unknown}; config.time_periods is {all_periods}"
                )
            periods = [p for p in all_periods if p in periods]

        stop = self.stage(stop_after) if stop_after else None
        skip = set()
        if start_at:
            if self.checkpoints is None:
                raise CheckpointError(f"Cannot resume at {start_at}: no checkpoint dir")
            run_skip, period_skip = self.skipped_stages(start_at)
            skip = {s.name for s in run_skip + period_skip}
            order = [s.name for s in self.run_stages + self.period_stages]
            if stop is not None and order.index(stop.name) < order.index(start_at):
                raise ValueError(f"--stop-after {stop.name} comes before --start-at {start_at}")
        if self.save_checkpoints:
            if start_at:
                self.checkpoints.start_resume(
                    self._rewritten_keys(start_at, periods), start_at, periods
                )
            else:
                self.checkpoints.start_full_run()

        self._first_stage_ran = False
        self._start_at = start_at
        for stage in self.run_stages:
            if stage.name in skip and not stage.always_run:
                self._load_stage(stage, ctx, None)
            else:
                self._run_stage(stage, ctx, None)
            if stage is stop:
                self._log(ctx, "Stopping after stage %s (--stop-after)", stage.name)
                return ctx
        for time_period in periods:
            period_state = PeriodState(time_period=time_period)
            ctx.periods[time_period] = period_state
            for stage in self.period_stages:
                if stage.name in skip and not stage.always_run:
                    self._load_stage(stage, ctx, period_state)
                else:
                    self._run_stage(stage, ctx, period_state)
                if stage is stop:
                    self._log(ctx, "Stopping %s after stage %s (--stop-after)", time_period, stage.name)
                    break
        return ctx

    def _rewritten_keys(self, start_at, periods):
        """Manifest keys a resume at start_at replaces (or makes stale)."""
        start = self.stage(start_at)
        stages = self.checkpoints.manifest["stages"]
        if start.scope == "run":
            later = {s.name for s in self.run_stages[self.run_stages.index(start):]}
            # every period's tables were built from the run tables
            return [k for k in stages if k in later or "/" in k]
        later = self.period_stages[self.period_stages.index(start):]
        return [f"{p}/{s.name}" for p in periods for s in later]

    def on_stage_complete(self, stage, ctx, period_state) -> None:
        """Called after each stage that ran: saves its tables as a checkpoint."""
        if not self.save_checkpoints:
            return
        from network_builder.schemas import KEYED_SCHEMAS

        results = getattr(self, "_validation", {})
        tables = []
        for name, schema in stage.produces.items():
            value = self._get(stage, name, ctx, period_state)
            if isinstance(value, pd.DataFrame):
                tables.append(
                    (name, value, schema.__name__ if schema else None, results.get(name))
                )
            elif stage.tables_of(name, value) is not None:
                keyed = KEYED_SCHEMAS.get(name, {})
                for key, df in stage.tables_of(name, value).items():
                    if not isinstance(df, pd.DataFrame):
                        continue
                    key_schema = keyed.get(key)
                    tables.append(
                        (
                            f"{name}__{key}",
                            df,
                            key_schema.__name__ if key_schema else None,
                            results.get(f"{name}.{key}"),
                        )
                    )
            # anything else (the Emme project) is not a table: not saved
        period = period_state.time_period if period_state is not None else None
        self.checkpoints.save_stage(stage.name, period, tables)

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
        # (Inputs the stage also produces are validated as its outputs.)
        if not getattr(self, "_first_stage_ran", True):
            inputs = {k: v for k, v in stage.requires.items() if k not in stage.produces}
            self._validate(stage, inputs, ctx, period_state)
        self._first_stage_ran = True

        check_mutation = bool(getattr(ctx.config, "debug_mutation_check", False))
        if check_mutation:
            inputs_before = self._snapshot_inputs(stage, ctx, period_state)

        if logger is not None:
            logger.info("Stage %s started", label)
        start = datetime.datetime.now()
        stage.run(ctx, period_state)
        elapsed = datetime.datetime.now() - start

        if check_mutation:
            self._report_mutations(label, inputs_before, ctx)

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

    # ------------------------------------------------------------------ #
    # debug_mutation_check
    # ------------------------------------------------------------------ #
    def _snapshot_inputs(self, stage, ctx, period_state):
        """[(label, object, fingerprint or {key: id(table)})] for the required tables.

        Containers (dicts, NetworkData) are recorded by the identity of
        each table they hold, so replacing or adding a table in them is
        caught as well as changing a table.
        """
        from network_builder.pipeline.mutation import fingerprint, table_views

        snapshot = []
        for name in stage.requires:
            value = self._get(stage, name, ctx, period_state)
            views = table_views(name, value)
            if not isinstance(value, pd.DataFrame) and views:
                snapshot.append((name, value, {k: id(v) for k, v in views.items()}))
            for label, df in views.items():
                snapshot.append((label, df, fingerprint(df)))
        return snapshot

    def _report_mutations(self, stage_label, snapshot, ctx):
        """Log a warning for each required table the stage changed."""
        from network_builder.pipeline.mutation import describe_change, fingerprint, table_views

        found = getattr(self, "mutations", None)
        if found is None:
            found = self.mutations = []
        for label, obj, before in snapshot:
            if isinstance(obj, pd.DataFrame):
                changes = describe_change(before, fingerprint(obj))
            else:
                after = {k: id(v) for k, v in table_views(label, obj).items()}
                changes = []
                added = sorted(set(after) - set(before))
                removed = sorted(set(before) - set(after))
                replaced = sorted(k for k in after if k in before and after[k] != before[k])
                if added:
                    changes.append("tables added: " + ", ".join(added))
                if removed:
                    changes.append("tables removed: " + ", ".join(removed))
                if replaced:
                    changes.append("tables replaced: " + ", ".join(replaced))
            if changes:
                found.append((stage_label, label, changes))
                if ctx.logger is not None:
                    ctx.logger.warning(
                        "Mutation: stage %s changed its input %s: %s",
                        stage_label, label, "; ".join(changes),
                    )

    def _load_stage(self, stage, ctx, period_state):
        """Set a skipped stage's tables from its checkpoint, then validate them."""
        period = period_state.time_period if period_state is not None else None
        label = stage.name if period is None else f"{stage.name} [{period}]"
        if not stage.enabled(ctx, period):
            return
        store = self.checkpoints
        entry = store.entry(stage.name, period)
        if entry is None and period is not None and not (set(stage.produces) & _PERIOD_FIELDS):
            # A period stage that sets run-level tables (e.g. bike_slope,
            # computed on the first period only): use the period that ran it.
            for saved in store.entries_for(stage.name).values():
                entry = saved
                break
        if entry is None:
            raise CheckpointError(
                f"Cannot resume at {self._start_at}: no checkpoint for stage {label} "
                f"in {store.dir}. Resume from an earlier stage, or run the full build."
            )
        for name in stage.produces:
            if name in entry["tables"]:
                value = store.load_table(stage.name, period, entry, name)
            else:
                keys = [t for t in entry["tables"] if t.startswith(f"{name}__")]
                if not keys:
                    raise CheckpointError(
                        f"Cannot resume at {self._start_at}: the checkpoint of stage "
                        f"{label} has no table '{name}' (in {store.dir})"
                    )
                value = stage.with_tables(
                    ctx,
                    name,
                    None,
                    {
                        t[len(name) + 2:]: store.load_table(stage.name, period, entry, t)
                        for t in keys
                    },
                )
            self._set(name, value, ctx, period_state)
        self._log(ctx, "Stage %s loaded from checkpoint (completed %s)", label, entry["completed_at"])
        # Loaded tables are this run's inputs: check them like a first
        # stage's inputs (the first stage that runs then skips that check).
        self._validate(stage, stage.produces, ctx, period_state, suffix="loaded")
        self._first_stage_ran = True

    @staticmethod
    def _log(ctx, message, *args):
        if ctx.logger is not None:
            ctx.logger.info(message, *args)

    def _validate(self, stage, declared, ctx, period_state, suffix=None):
        """Validate the tables in declared ({attribute: schema}) for stage.

        Sets self._validation to {attribute or "attribute.key": "pass",
        "warn" or "off"} for the tables that have a schema.
        """
        mode = getattr(ctx.config, "schema_validation", "error")
        self._validation = {}
        if not declared:
            return
        tables = []
        for name, schema in declared.items():
            value = self._get(stage, name, ctx, period_state)
            view = stage.tables_of(name, value) if schema is None else None
            if schema is not None:
                tables.append((name, schema, value))
            elif view is not None:
                from network_builder.schemas import KEYED_SCHEMAS

                for key, key_schema in KEYED_SCHEMAS.get(name, {}).items():
                    if view.get(key) is not None:
                        tables.append((f"{name}.{key}", key_schema, view[key]))
        if mode == "off":
            self._validation = {label: "off" for label, _, _ in tables}
            return
        if not tables:
            return

        from network_builder.schemas import for_config, validate_table

        prefix = stage.name
        if period_state is not None:
            prefix = f"{stage.name}__{period_state.time_period}"
        if suffix:
            prefix = f"{prefix}__{suffix}"
        failures_dir = None
        if getattr(ctx, "file_system", None) is not None:
            failures_dir = ctx.file_system.log_dir / "schema_failures"
        validated = {}
        for label, schema, df in tables:
            schema = for_config(schema, ctx.config)  # the config's schema classes
            result = {}
            failures = validate_table(
                schema, df, f"{prefix}__{label}", mode, ctx.logger, failures_dir,
                result=result,
            )
            self._validation[label] = "pass" if failures is None else "warn"
            if "validated" in result:
                validated[label] = result["validated"]
        self._use_validated(stage, declared, validated, ctx, period_state)

    def _use_validated(self, stage, declared, validated, ctx, period_state):
        """Put the validated (dtype-coerced) tables in place of the originals.

        validated: {attribute or "attribute.key": validated table}.
        """
        for name, schema in declared.items():
            if schema is not None:
                if name in validated:
                    self._set(name, validated[name], ctx, period_state)
                continue
            keyed = {
                label.split(".", 1)[1]: df
                for label, df in validated.items()
                if label.startswith(f"{name}.")
            }
            if keyed:
                value = self._get(stage, name, ctx, period_state)
                self._set(name, stage.with_tables(ctx, name, value, keyed), ctx, period_state)

    def _trim(self, stage, ctx, period_state):
        """Drop the columns the produced tables' schemas do not declare."""
        from network_builder.schemas import KEYED_SCHEMAS, config_columns, for_config, trim_to_schema

        def trim(schema, df):
            schema = for_config(schema, ctx.config)  # the config's schema classes
            return trim_to_schema(schema, df, config_columns(ctx.config, schema))

        for name, schema in stage.produces.items():
            value = self._get(stage, name, ctx, period_state)
            if schema is not None:
                self._set(name, trim(schema, value), ctx, period_state)
            elif name in KEYED_SCHEMAS and stage.tables_of(name, value) is not None:
                keyed = KEYED_SCHEMAS[name]
                trimmed = {
                    key: trim(keyed[key], df)
                    for key, df in stage.tables_of(name, value).items()
                    if key in keyed and df is not None
                }
                self._set(name, stage.with_tables(ctx, name, value, trimmed), ctx, period_state)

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
