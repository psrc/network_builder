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
import inro.emme.database.emmebank as _eb
import inro.emme.desktop.app as app
import json
from shutil import copy2 as shcopy
import os
from network_builder.core.emme_utilities import EmmeProject
from network_builder.core.emme_utilities import EmmeNetwork
from network_builder.utils.validate_settings import ValidateSettings
from network_builder.utils.validate_settings import ValidateTableSettings
from network_builder.utils.file_system import FileSystem
from network_builder.utils.log_controller import setup_custom_logger
from network_builder.utils.data_sources import NetworkData
from network_builder.steps.once_from_am import (
    build_headways,
    build_transit_stops,
    build_zone_tables,
)
from network_builder.steps.outputs import (
    write_headways,
    write_period_shapefiles,
    write_transit_segments_csv,
    write_transit_stops,
    write_zone_files,
)
from network_builder.steps.period import (
    add_link_weight,
    assemble_period_network,
    build_model_links,
    compute_bike_slope,
    finalize_links,
    trace_transit,
)
from network_builder.steps.run_once import (
    build_hov_system,
    build_turns,
    select_scenario_edges,
    thin_network,
)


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


def create_emme_bank(file_system, config):
    """Create an Emme bank and scenario."""
    emmebank_dimensions_dict = json.load(open(file_system.configs_dir/"emme_bank_dimensions.json"))
    bank_path = Path(file_system.emme_dir/"emmebank")
    emmebank = _eb.create(bank_path, emmebank_dimensions_dict)
    emmebank.title = config.emmebank_title
    emmebank.unit_of_length = "mi"
    emmebank.coord_unit_length = 0.0001894
    scenario = emmebank.create_scenario(999)
    # project
    project = app.create_project(file_system.emme_dir, "emme_networks")
    desktop = app.start_dedicated(False, "SEC", project)
    data_explorer = desktop.data_explorer()
    database = data_explorer.add_database(bank_path)
    # open the database added so that there is an active one
    database.open()
    desktop.project.save()
    desktop.close()
    emme_toolbox_path = Path(f"{os.environ['EMMEPATH']}/toolboxes")
    shcopy(emme_toolbox_path/"standard.mtbx", file_system.emme_dir/"emme_networks")



def run(args):
    """
    Implements the 'run' sub-command, which
    runs network builder using the specified
    configs.
    """

    pd.options.display.float_format = "{:.4f}".format
    mp.freeze_support()
    build_network(args.configs_dir)
    sys.exit()


def build_network(configs_dir):
    start_time = datetime.datetime.now()
    config = yaml.safe_load(open(Path(f"{configs_dir}/config.yaml")))
    tables_config = yaml.safe_load(open(Path(f"{configs_dir}/tables_config.yaml")))
    config = ValidateSettings(**config)
    tables_config = ValidateTableSettings(**tables_config)

    file_system = FileSystem(config, configs_dir)
    

    # tart_transit_pool(1)

    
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

    scenario_edges = select_scenario_edges(network_data, config, logger)
    scenario_edges, scenario_junctions = thin_network(
        scenario_edges, network_data, config, logger
    )
    turn_df = build_turns(
        scenario_edges, network_data.gdf_TurnMovements, config, logger
    )

    # TODO: everything from the HOV system onward (per-period networks, build
    # files, shapefiles, transit segments) only runs when create_emme_network
    # is true, even the outputs that do not need Emme.
    if config.create_emme_network:
        logger.info("creating emme bank")
        create_emme_bank(file_system, config)

        my_project = EmmeProject(
            file_system.emme_dir/"emme_networks/emme_networks.emp"
        )
        os.path.join(file_system.emme_dir/"emme_networks")

        hov_tables = build_hov_system(scenario_edges, scenario_junctions, config, logger)
        scenario_edges = hov_tables["edges"]

        bike_slope = pd.DataFrame()

        for time_period in config.time_periods:
            dir = file_system.shapefile_dir/f"{time_period}"
            file_system.create_directory([dir])

            tod_edges, tod_junctions = assemble_period_network(
                scenario_edges, scenario_junctions, hov_tables, time_period, crs
            )
            model_links, model_nodes = build_model_links(
                tod_edges, tod_junctions, time_period, config, logger
            )
            model_links = add_link_weight(model_links)

            transit_segments = trace_transit(
                model_links,
                network_data.gdf_TransitLines,
                network_data.gdf_TransitPoints,
                time_period,
                config,
                logger,
            )
            has_transit = transit_segments is not None
            if has_transit and config.save_network_files:
                write_transit_segments_csv(transit_segments, time_period, file_system)

            # Use AM network to create zone, park and ride, and transit stops files
            if time_period == "AM":
                taz_index, p_r_nodes, fare_zones = build_zone_tables(
                    model_nodes, network_data, config, logger
                )
                write_zone_files(taz_index, p_r_nodes, fare_zones, file_system)

                headways = build_headways(network_data, config, logger)
                write_headways(headways, file_system)

                transit_stops = build_transit_stops(network_data, config)
                write_transit_stops(transit_stops, file_system)

            # TODO: bike slope is computed on the first period's links (again
            # on later periods only while the result is empty) and joined by
            # (i, j) to every period's links.
            if config.build_bike_network:  # Only run this once
                # Only run this for one time period:
                if len(bike_slope) == 0:
                    bike_slope = compute_bike_slope(model_links, config, logger)
                model_links = finalize_links(model_links, bike_slope)
            else:
                model_links = finalize_links(model_links, None)

            if config.save_network_files:
                write_period_shapefiles(model_links, model_nodes, time_period, file_system)

            if config.create_emme_network:
                if has_transit:
                    model_nodes["invt"] = 1
                    model_nodes["wait"] = 2
                    model_nodes["hdwfr"] = 0.5

                    emme_network = EmmeNetwork(
                        my_project,
                        time_period,
                        network_data.gdf_TransitLines,
                        model_links,
                        model_nodes,
                        turn_df,
                        config,
                        logger,
                        file_system,
                        transit_segments,
                    )
                else:
                    emme_network = EmmeNetwork(
                        my_project,
                        time_period,
                        network_data.gdf_TransitLines,
                        model_links,
                        model_nodes,
                        turn_df,
                        config,
                        logger,
                        file_system,
                    )
                emme_network.load_network()

            if config.export_build_files:
                my_project.change_primary_scenario(time_period)

                path = file_system.roadway_dir/f"{time_period.lower()}_roadway.in"
                
                my_project.export_base_network(path)

                if has_transit:
                    path = file_system.transit_dir/f"{time_period.lower()}_transit.in"
                    my_project.export_transit(path)

                path = file_system.turns_dir/f"{time_period.lower()}_turns.in"              
                my_project.export_turns(path)
                
                path = file_system.extra_attributes_dir/f"{time_period.lower()}_link_attributes.in"

                my_project.export_extra_attributes(["LINK"], path)
                my_project.export_extra_attributes(["NODE"], path)
                if has_transit:
                    my_project.export_extra_attributes(["TRANSIT_LINE"], path)

                path = file_system.shape_dir/f"{time_period.lower()}_shape.in"
                my_project.export_shape(path)

    end_time = datetime.datetime.now()
    elapsed_total = end_time - start_time
    logger.info(
        "------------------------RUN ENDING_----------------------------------------------"
    )
    logger.info("TOTAL RUN TIME %s" % str(elapsed_total))

    print("Done!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    add_run_args(parser)
    args = parser.parse_args()
    sys.exit(run(args))
