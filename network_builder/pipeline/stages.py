"""The build's stages: thin wrappers around the step functions.

Each stage reads its inputs from the BuildContext / PeriodState, calls one
step function from network_builder.steps and assigns the results. The order
is set in network_builder.pipeline (RUN_STAGES, PERIOD_STAGES).

Importing this module does not import the Emme modules (inro): the Emme
stages (05_create_emme_bank, 25_load_emme_period, 26_export_build_files)
import them when they run.
"""

from __future__ import annotations

from network_builder.pipeline.stage import Stage
from network_builder.utils.data_sources import NetworkData
from network_builder.schemas import (
    FinalLinks,
    Headways,
    HOVFlaggedEdges,
    ModelLinks,
    ModelNodes,
    ModelTurns,
    ParkRideNodes,
    ScenarioEdges,
    TazIndex,
    ThinnedEdges,
    ThinnedJunctions,
    TransitSegments,
    TransitStops,
    WeightedLinks,
)
from network_builder.steps.once_from_am import (
    build_headways,
    build_transit_stops,
    build_zone_tables,
)
from network_builder.steps.outputs import (
    create_emme_bank,
    export_build_files,
    load_emme_period,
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
    period_route_ids,
    trace_transit,
)
from network_builder.steps.run_once import (
    build_hov_system,
    build_turns,
    filter_in_service_edges,
    flag_edges_from_projects,
    thin_network,
)


# --------------------------------------------------------------------------- #
# Conditions
# --------------------------------------------------------------------------- #
class ConditionalStage(Stage):
    """A stage with an extra condition, when(ctx, period)."""

    def enabled(self, ctx, period=None) -> bool:
        return self.when(ctx, period)

    def when(self, ctx, period=None) -> bool:
        return True


class EmmeStage(ConditionalStage):
    """A stage that uses Emme: runs only when config.create_emme_network is
    true (and its own when()). The other stages run either way."""

    def enabled(self, ctx, period=None) -> bool:
        return bool(ctx.config.create_emme_network) and self.when(ctx, period)


def period_has_routes(ctx, period) -> bool:
    """Whether any transit line runs in the period (Headway_<period> > 0)."""
    return len(period_route_ids(ctx.network_data.gdf_TransitLines, period)) > 0


# --------------------------------------------------------------------------- #
# Run-scope stages
# --------------------------------------------------------------------------- #
class ValidateInputsStage(Stage):
    """Check the NetworkData input tables, trim them, and checkpoint them.

    The runner does the work, as for any stage's outputs: it validates the
    tables against INPUT_SCHEMAS (schemas.KEYED_SCHEMAS["network_data"],
    following schema_validation; negative lane counts stop the build),
    trims them to their schemas, and saves every input table to the
    checkpoint. A resumed build loads them from there instead of reading
    the data sources again, so it uses the inputs the checkpoints were
    built from.
    """

    name = "00_validate_inputs"
    requires = {"network_data": None}
    produces = {"network_data": None}

    def run(self, ctx, period_state=None):
        pass  # the runner validates, trims and saves network_data

    def tables_of(self, name, value):
        return value.tables()

    def with_tables(self, ctx, name, value, tables):
        if value is None:  # loaded from a checkpoint
            return NetworkData.from_tables(ctx.config, ctx.tables_config, tables)
        for key, table in tables.items():
            setattr(value, key, table)
        return value


class FlagProjectEdgesStage(Stage):
    name = "01_flag_project_edges"
    requires = {"network_data": None}
    produces = {"edges": ScenarioEdges}

    def enabled(self, ctx, period=None):
        return bool(ctx.config.update_network_from_projects)

    def run(self, ctx, period_state=None):
        ctx.edges = flag_edges_from_projects(ctx.network_data, ctx.config, ctx.logger)


class FilterInServiceEdgesStage(Stage):
    name = "02_filter_in_service_edges"
    requires = {"network_data": None}
    produces = {"edges": ScenarioEdges}

    def enabled(self, ctx, period=None):
        return not ctx.config.update_network_from_projects

    def run(self, ctx, period_state=None):
        ctx.edges = filter_in_service_edges(ctx.network_data, ctx.config)


class ThinNetworkStage(Stage):
    name = "03_thin_network"
    requires = {"edges": ScenarioEdges, "network_data": None}
    produces = {"edges": ThinnedEdges, "junctions": ThinnedJunctions}

    def run(self, ctx, period_state=None):
        ctx.edges, ctx.junctions = thin_network(
            ctx.edges, ctx.network_data, ctx.config, ctx.logger
        )


class BuildTurnsStage(Stage):
    name = "04_build_turns"
    requires = {"edges": ThinnedEdges, "network_data": None}
    produces = {"turns": ModelTurns}

    def run(self, ctx, period_state=None):
        ctx.turns = build_turns(
            ctx.edges, ctx.network_data.gdf_TurnMovements, ctx.config, ctx.logger
        )


class CreateEmmeBankStage(EmmeStage):
    name = "05_create_emme_bank"
    always_run = True
    requires = {"file_system": None}
    produces = {"emme_project": None}

    def run(self, ctx, period_state=None):
        ctx.logger.info("creating emme bank")
        from network_builder.core.emme_utilities import EmmeProject

        create_emme_bank(ctx.file_system, ctx.config)
        ctx.emme_project = EmmeProject(
            ctx.file_system.emme_dir/"emme_networks/emme_networks.emp"
        )


class BuildHovSystemStage(ConditionalStage):
    name = "06_build_hov_system"
    requires = {"edges": ThinnedEdges, "junctions": ThinnedJunctions}
    produces = {"hov_tables": None, "edges": HOVFlaggedEdges}

    def run(self, ctx, period_state=None):
        ctx.hov_tables = build_hov_system(ctx.edges, ctx.junctions, ctx.config, ctx.logger)
        ctx.edges = ctx.hov_tables["edges"]


# --------------------------------------------------------------------------- #
# Period-scope stages
# --------------------------------------------------------------------------- #
class PreparePeriodDirStage(ConditionalStage):
    """Create (or empty) shapefiles/<period>."""

    name = "10_prepare_period_dir"
    always_run = True
    scope = "period"
    requires = {"file_system": None}

    def run(self, ctx, period_state=None):
        period_dir = ctx.file_system.shapefile_dir/f"{period_state.time_period}"
        ctx.file_system.create_directory([period_dir])


class AssemblePeriodNetworkStage(ConditionalStage):
    name = "11_assemble_period_network"
    scope = "period"
    requires = {"edges": HOVFlaggedEdges, "junctions": ThinnedJunctions, "hov_tables": None}
    # tod_edges mixes edge, weave and HOV rows: no one schema fits them.
    produces = {"tod_edges": None, "tod_junctions": ThinnedJunctions}

    def run(self, ctx, period_state=None):
        period_state.tod_edges, period_state.tod_junctions = assemble_period_network(
            ctx.edges, ctx.junctions, ctx.hov_tables, period_state.time_period, ctx.crs
        )


class BuildModelLinksStage(ConditionalStage):
    name = "12_build_model_links"
    scope = "period"
    requires = {"tod_edges": None, "tod_junctions": ThinnedJunctions}
    produces = {"model_links": ModelLinks, "model_nodes": ModelNodes}

    def run(self, ctx, period_state=None):
        period_state.model_links, period_state.model_nodes = build_model_links(
            period_state.tod_edges,
            period_state.tod_junctions,
            period_state.time_period,
            ctx.config,
            ctx.logger,
        )


class AddLinkWeightStage(ConditionalStage):
    name = "13_add_link_weight"
    scope = "period"
    requires = {"model_links": ModelLinks}
    produces = {"model_links": WeightedLinks}

    def run(self, ctx, period_state=None):
        period_state.model_links = add_link_weight(period_state.model_links)


class TraceTransitStage(ConditionalStage):
    """Runs only when the period has transit routes; otherwise
    transit_segments stays None."""

    name = "14_trace_transit"
    scope = "period"
    requires = {"model_links": WeightedLinks, "network_data": None}
    produces = {"transit_segments": TransitSegments}

    def when(self, ctx, period=None):
        return period_has_routes(ctx, period)

    def run(self, ctx, period_state=None):
        period_state.transit_segments = trace_transit(
            period_state.model_links,
            ctx.network_data.gdf_TransitLines,
            ctx.network_data.gdf_TransitPoints,
            period_state.time_period,
            ctx.config,
            ctx.logger,
        )


class WriteTransitSegmentsStage(ConditionalStage):
    name = "15_write_transit_segments_csv"
    always_run = True
    scope = "period"
    requires = {"transit_segments": TransitSegments}

    def when(self, ctx, period=None):
        return bool(ctx.config.save_network_files) and period_has_routes(ctx, period)

    def run(self, ctx, period_state=None):
        write_transit_segments_csv(
            period_state.transit_segments, period_state.time_period, ctx.file_system
        )


class AmOnlyStage(ConditionalStage):
    """Runs once, on the AM period."""

    scope = "period"

    def when(self, ctx, period=None):
        return period == "AM"


class BuildZoneTablesStage(AmOnlyStage):
    name = "16_build_zone_tables"
    requires = {"model_nodes": ModelNodes, "network_data": None}
    produces = {"taz_index": TazIndex, "p_r_nodes": ParkRideNodes, "fare_zones": None}

    def run(self, ctx, period_state=None):
        ctx.taz_index, ctx.p_r_nodes, ctx.fare_zones = build_zone_tables(
            period_state.model_nodes, ctx.network_data, ctx.config, ctx.logger
        )


class WriteZoneFilesStage(AmOnlyStage):
    name = "17_write_zone_files"
    always_run = True
    requires = {"taz_index": TazIndex, "p_r_nodes": ParkRideNodes, "fare_zones": None}

    def run(self, ctx, period_state=None):
        write_zone_files(ctx.taz_index, ctx.p_r_nodes, ctx.fare_zones, ctx.file_system)


class BuildHeadwaysStage(AmOnlyStage):
    name = "18_build_headways"
    requires = {"network_data": None}
    produces = {"headways": Headways}

    def run(self, ctx, period_state=None):
        ctx.headways = build_headways(ctx.network_data, ctx.config, ctx.logger)


class WriteHeadwaysStage(AmOnlyStage):
    name = "19_write_headways"
    always_run = True
    requires = {"headways": Headways}

    def run(self, ctx, period_state=None):
        write_headways(ctx.headways, ctx.file_system)


class BuildTransitStopsStage(AmOnlyStage):
    name = "20_build_transit_stops"
    requires = {"network_data": None}
    produces = {"transit_stops": TransitStops}

    def run(self, ctx, period_state=None):
        ctx.transit_stops = build_transit_stops(ctx.network_data, ctx.config)


class WriteTransitStopsStage(AmOnlyStage):
    name = "21_write_transit_stops"
    always_run = True
    requires = {"transit_stops": TransitStops}

    def run(self, ctx, period_state=None):
        write_transit_stops(ctx.transit_stops, ctx.file_system)


class ComputeBikeSlopeStage(ConditionalStage):
    """TODO: bike slope is computed on the first period's links (again on a
    later period only while the result is empty) and joined by (i, j) to
    every period's links. Kept as is for now."""

    name = "22_compute_bike_slope"
    scope = "period"
    requires = {"model_links": WeightedLinks}
    produces = {"bike_slope": None}

    def when(self, ctx, period=None):
        not_computed = ctx.bike_slope is None or len(ctx.bike_slope) == 0
        return bool(ctx.config.build_bike_network) and not_computed

    def run(self, ctx, period_state=None):
        ctx.bike_slope = compute_bike_slope(period_state.model_links, ctx.config, ctx.logger)


class FinalizeLinksStage(ConditionalStage):
    name = "23_finalize_links"
    scope = "period"
    requires = {"model_links": WeightedLinks}
    produces = {"model_links": FinalLinks}

    def run(self, ctx, period_state=None):
        bike_slope = ctx.bike_slope if ctx.config.build_bike_network else None
        period_state.model_links = finalize_links(period_state.model_links, bike_slope)


class WritePeriodShapefilesStage(ConditionalStage):
    name = "24_write_period_shapefiles"
    always_run = True
    scope = "period"
    requires = {"model_links": FinalLinks, "model_nodes": ModelNodes}

    def when(self, ctx, period=None):
        return bool(ctx.config.save_network_files)

    def run(self, ctx, period_state=None):
        write_period_shapefiles(
            period_state.model_links,
            period_state.model_nodes,
            period_state.time_period,
            ctx.file_system,
        )


class LoadEmmePeriodStage(EmmeStage):
    name = "25_load_emme_period"
    always_run = True
    scope = "period"
    requires = {
        "emme_project": None,
        "model_links": FinalLinks,
        "model_nodes": ModelNodes,
        "turns": ModelTurns,
        "network_data": None,
    }

    def run(self, ctx, period_state=None):
        load_emme_period(
            ctx.emme_project,
            period_state.time_period,
            ctx.network_data.gdf_TransitLines,
            period_state.model_links,
            period_state.model_nodes,
            ctx.turns,
            period_state.transit_segments,
            ctx.config,
            ctx.logger,
            ctx.file_system,
        )


class ExportBuildFilesStage(EmmeStage):
    name = "26_export_build_files"
    always_run = True
    scope = "period"
    requires = {"emme_project": None}

    def when(self, ctx, period=None):
        return bool(ctx.config.export_build_files)

    def run(self, ctx, period_state=None):
        export_build_files(
            ctx.emme_project,
            period_state.time_period,
            period_state.transit_segments is not None,
            ctx.file_system,
        )
