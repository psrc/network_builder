import sys
import argparse
# geopandas (and its GDAL DLLs) must load before the Emme inro modules;
# importing inro first fails with "DLL load failed while importing _services".
import geopandas  # noqa: F401
import pandas as pd
import yaml
import datetime
import multiprocessing as mp
from pathlib import Path
from network_builder.utils.validate_settings import ValidateSettings
from network_builder.utils.validate_settings import ValidateTableSettings
from network_builder.utils.file_system import FileSystem
from network_builder.utils.log_controller import setup_custom_logger
from network_builder.utils.data_sources import NetworkData
from network_builder.pipeline import BuildContext, BuildError, default_pipeline
from network_builder.pipeline.checkpoints import CheckpointError, CheckpointStore, config_hash
from pandera.errors import SchemaErrors

from network_builder.schemas import DataError, schemas_for


def add_run_args(parser, multiprocess=True):
    """
    Run command args
    """
    parser.add_argument(
        "-c",
        "--configs_dir",
        type=str,
        metavar="PATH",
        help="path to configs dir",
    )
    parser.add_argument(
        "--schema",
        metavar="PATH",
        help="schema file of this implementation (Python; see "
        "network_builder/schemas/custom.py); overrides config schema_file",
    )
    parser.add_argument(
        "--list-stages",
        action="store_true",
        help="print the pipeline stages in run order and exit; with -c, also "
        "show which stages have a valid checkpoint",
    )
    parser.add_argument(
        "--start-at",
        metavar="STAGE",
        help="resume at this stage: load the earlier stages' tables from the "
        "checkpoints instead of running them (output stages always run)",
    )
    parser.add_argument(
        "--stop-after",
        metavar="STAGE",
        help="stop after this stage (checkpoints are still saved)",
    )
    parser.add_argument(
        "--periods",
        metavar="AM,PM",
        help="run only these time periods (comma-separated)",
    )
    parser.add_argument(
        "--debug-mutation-check",
        action="store_true",
        help="warn when a stage changes one of its input tables (slow)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="resume even if the configs changed since the checkpoints were saved",
    )


def format_stages(description):
    """Format Pipeline.describe() as a table."""
    lines = []
    for scope in ("run", "period"):
        title = "Run once" if scope == "run" else "Per time period"
        lines.append(f"{title}:")
        for stage in (s for s in description if s["scope"] == scope):
            lines.append(f"  {stage['name']}")
            lines.append(f"      requires: {', '.join(stage['requires']) or '-'}")
            lines.append(f"      produces: {', '.join(stage['produces']) or '-'}")
    return "\n".join(lines)


def checkpoint_status(pipeline, store, periods):
    """Per stage: which periods (or the run) have a valid checkpoint."""
    lines = []
    if store.manifest is None:
        return [f"No checkpoints in {store.dir}"]
    stale = store.manifest.get("config_hash") != store.config_hash
    lines.append(
        f"Checkpoints in {store.dir} (saved from git {store.manifest.get('git_commit')}, "
        f"started {store.manifest.get('started_at')})"
    )
    if stale:
        lines.append("  The configs changed since: a resume needs --force.")
    for stage in pipeline.run_stages:
        entry = store.valid_entry(stage.name)
        state = f"saved {entry['completed_at']}" if entry else "-"
        lines.append(f"  {stage.name:<34} {state}")
    for stage in pipeline.period_stages:
        saved = [p for p in periods if store.valid_entry(stage.name, p)]
        state = "saved: " + ",".join(saved) if saved else "-"
        lines.append(f"  {stage.name:<34} {state}")
    return lines


def load_config(configs_dir, schema=None):
    """config.yaml of configs_dir. Relative paths in it (parquet_dir,
    schema_file) are relative to configs_dir; schema (--schema, relative to
    the current folder) replaces schema_file."""
    config = yaml.safe_load(open(Path(f"{configs_dir}/config.yaml")))
    for setting in ("parquet_dir", "schema_file"):
        if config.get(setting) and not Path(config[setting]).is_absolute():
            config[setting] = str((Path(configs_dir) / config[setting]).resolve())
    if schema:
        config["schema_file"] = str(Path(schema).resolve())
    return ValidateSettings(**config)


def run(args):
    """
    Implements the 'run' sub-command, which
    runs network builder using the specified
    configs.
    """
    if args.list_stages:
        pipeline = default_pipeline()
        print(format_stages(pipeline.describe()))
        if args.configs_dir:
            config = load_config(args.configs_dir, args.schema)
            store = CheckpointStore(
                config.checkpoint_dir, config_hash(args.configs_dir, config.schema_file)
            )
            print()
            print("\n".join(checkpoint_status(pipeline, store, config.time_periods)))
        sys.exit()

    pd.options.display.float_format = "{:.4f}".format
    mp.freeze_support()
    periods = [p.strip() for p in args.periods.split(",")] if args.periods else None
    build_network(
        args.configs_dir,
        start_at=args.start_at,
        stop_after=args.stop_after,
        periods=periods,
        force=args.force,
        debug_mutation_check=args.debug_mutation_check,
        schema=args.schema,
    )
    sys.exit()


def build_context(configs_dir, config=None, wipe_mode="full", read_inputs=True):
    """Load the config and inputs, and return a BuildContext ready to run.

    wipe_mode "resume" keeps the checkpoint dir (see FileSystem).
    read_inputs False leaves network_data None: a resumed build loads the
    input tables from the checkpoint of 00_validate_inputs.
    """
    if config is None:
        config = load_config(configs_dir)
    tables_config = yaml.safe_load(open(Path(f"{configs_dir}/tables_config.yaml")))
    tables_config = ValidateTableSettings(**tables_config)

    file_system = FileSystem(config, configs_dir, wipe_mode=wipe_mode)

    logger = setup_custom_logger("main_logger", file_system, config)
    logger.info("Network Builder Started")
    logger.info(f"Configs Dir set to {configs_dir}")
    file_system.set_logger(logger)

    network_data = None
    if read_inputs:
        network_data = NetworkData(config, tables_config)
        logger.info("Finished data import")
        # Scenario node id of each transit stop; used when tracing transit routes.
        network_data.gdf_TransitPoints["NewNodeID"] = (
            network_data.gdf_TransitPoints.PSRCJunctID + config.node_offset
        )

    if config.output_crs:
        crs = config.output_crs
    else:
        crs = config.input_crs

    return BuildContext(
        config=config,
        tables_config=tables_config,
        file_system=file_system,
        logger=logger,
        network_data=network_data,
        crs=crs,
    )


def preflight_resume(pipeline, store, config, start_at, force):
    """Check a resume before anything is removed or loaded.

    Raises CheckpointError when the manifest is missing, the configs
    changed (without force) or a skipped run stage has no checkpoint.
    Period stages are checked as they are loaded (whether they ran can
    depend on the inputs).
    """
    store.check_resume(force=force)
    run_skip, _ = pipeline.skipped_stages(start_at)
    probe = BuildContext(config=config)
    for stage in run_skip:
        if stage.always_run:
            continue
        try:
            enabled = stage.enabled(probe)
        except AttributeError:  # needs more than the config
            continue
        if not enabled:
            continue
        entry = store.valid_entry(stage.name)
        if entry is None:
            raise CheckpointError(
                f"Cannot resume at {start_at}: no valid checkpoint for stage "
                f"{stage.name} in {store.dir}. Resume from an earlier stage, or "
                "run the full build."
            )
        for name in stage.produces:
            saved = entry["tables"]
            if name not in saved and not any(t.startswith(f"{name}__") for t in saved):
                raise CheckpointError(
                    f"Cannot resume at {start_at}: the checkpoint of stage "
                    f"{stage.name} has no table '{name}' (saved by an older "
                    "version?). Run the full build."
                )


def build_network(
    configs_dir, start_at=None, stop_after=None, periods=None, force=False,
    debug_mutation_check=False, schema=None,
):
    start_time = datetime.datetime.now()

    config = load_config(configs_dir, schema)
    if debug_mutation_check:
        config.debug_mutation_check = True
    pipeline = default_pipeline()
    store = None
    if config.save_checkpoints or start_at:
        store = CheckpointStore(config.checkpoint_dir, config_hash(configs_dir, config.schema_file))
    pipeline.checkpoints = store
    pipeline.save_checkpoints = bool(config.save_checkpoints and store is not None)
    try:
        # Load and check the schemas (schema file, time periods), the stage
        # names and a resume before removing any output.
        schemas_for(config)
        for name in (start_at, stop_after):
            if name:
                pipeline.stage(name)
        unknown = [p for p in periods or [] if p not in config.time_periods]
        if unknown:
            raise ValueError(
                f"Unknown time period(s) {unknown}; config time_periods is {config.time_periods}"
            )
        if start_at and stop_after:
            order = [st.name for st in pipeline.run_stages + pipeline.period_stages]
            if order.index(stop_after) < order.index(start_at):
                raise ValueError(f"--stop-after {stop_after} comes before --start-at {start_at}")
        if start_at:
            preflight_resume(pipeline, store, config, start_at, force)
    except (ValueError, CheckpointError) as exc:
        # Before the logger exists (nothing has been removed or written).
        print(f"Cannot run: {exc}", file=sys.stderr)
        sys.exit(2)

    # A resume past 00_validate_inputs loads the input tables from its
    # checkpoint instead of reading the data sources.
    read_inputs = True
    if start_at:
        run_skip, _ = pipeline.skipped_stages(start_at)
        read_inputs = not any("network_data" in st.produces for st in run_skip)
    ctx = build_context(
        configs_dir,
        config,
        wipe_mode="resume" if start_at else "full",
        read_inputs=read_inputs,
    )
    if start_at:
        ctx.logger.info("Resuming at stage %s from checkpoints in %s", start_at, store.dir)
        if store.manifest.get("config_hash") != store.config_hash:
            ctx.logger.warning(
                "The configs changed since the checkpoints were saved; resuming anyway (--force)."
            )
    try:
        pipeline.run(ctx, start_at=start_at, stop_after=stop_after, periods=periods)
    except (DataError, BuildError) as exc:
        # Data errors were logged row by row by the schema check.
        ctx.logger.error("Build stopped: %s", exc)
        sys.exit(1)
    except SchemaErrors as exc:
        # schema_validation "error": each failing check was logged.
        ctx.logger.error(
            "Build stopped: %s failed its schema checks (schema_validation: error); "
            "see the Schema lines above and %s",
            exc.schema.name, ctx.file_system.log_dir / "schema_failures",
        )
        sys.exit(1)
    except CheckpointError as exc:
        ctx.logger.error("Build stopped: %s", exc)
        sys.exit(2)

    end_time = datetime.datetime.now()
    elapsed_total = end_time - start_time
    ctx.logger.info(
        "------------------------RUN ENDING_----------------------------------------------"
    )
    ctx.logger.info("TOTAL RUN TIME %s" % str(elapsed_total))

    ctx.logger.info("Done!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    add_run_args(parser)
    args = parser.parse_args()
    sys.exit(run(args))
