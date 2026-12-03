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
from network_builder.pipeline import BuildContext, default_pipeline
from network_builder.schemas import DataError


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
        "--list-stages",
        action="store_true",
        help="print the pipeline stages in run order and exit",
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


def run(args):
    """
    Implements the 'run' sub-command, which
    runs network builder using the specified
    configs.
    """
    if args.list_stages:
        print(format_stages(default_pipeline().describe()))
        sys.exit()

    pd.options.display.float_format = "{:.4f}".format
    mp.freeze_support()
    build_network(args.configs_dir)
    sys.exit()


def build_context(configs_dir):
    """Load the config and inputs, and return a BuildContext ready to run."""
    config = yaml.safe_load(open(Path(f"{configs_dir}/config.yaml")))
    tables_config = yaml.safe_load(open(Path(f"{configs_dir}/tables_config.yaml")))
    config = ValidateSettings(**config)
    tables_config = ValidateTableSettings(**tables_config)

    file_system = FileSystem(config, configs_dir)

    logger = setup_custom_logger("main_logger", file_system, config)
    logger.info("Network Builder Started")
    logger.info(f"Configs Dir set to {configs_dir}")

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


def build_network(configs_dir):
    start_time = datetime.datetime.now()

    ctx = build_context(configs_dir)
    try:
        default_pipeline().run(ctx)
    except DataError as exc:
        # Data errors were logged row by row by the schema check.
        ctx.logger.error("Build stopped: %s", exc)
        print(f"Build stopped: {exc}")
        sys.exit(1)

    end_time = datetime.datetime.now()
    elapsed_total = end_time - start_time
    ctx.logger.info(
        "------------------------RUN ENDING_----------------------------------------------"
    )
    ctx.logger.info("TOTAL RUN TIME %s" % str(elapsed_total))

    print("Done!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    add_run_args(parser)
    args = parser.parse_args()
    sys.exit(run(args))
