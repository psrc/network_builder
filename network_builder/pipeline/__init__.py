"""Build pipeline: a BuildContext, Stage classes and the Pipeline runner.

RUN_STAGES and PERIOD_STAGES are the default stage lists, in run order.
They are created on first access, because the concrete stages import the
Emme modules; importing the runner or Stage alone does not.
"""

from network_builder.pipeline.context import BuildContext, PeriodState
from network_builder.pipeline.runner import Pipeline, StageError
from network_builder.pipeline.stage import BuildError, Stage

__all__ = [
    "BuildContext",
    "BuildError",
    "PeriodState",
    "Pipeline",
    "Stage",
    "StageError",
    "RUN_STAGES",
    "PERIOD_STAGES",
    "default_pipeline",
]


def _default_stage_lists():
    from network_builder.pipeline import stages as s

    run_stages = [
        s.ValidateInputsStage(),
        s.FlagProjectEdgesStage(),
        s.FilterInServiceEdgesStage(),
        s.ThinNetworkStage(),
        s.BuildTurnsStage(),
        s.CreateEmmeBankStage(),
        s.BuildHovSystemStage(),
    ]
    period_stages = [
        s.PreparePeriodDirStage(),
        s.AssemblePeriodNetworkStage(),
        s.BuildModelLinksStage(),
        s.AddLinkWeightStage(),
        s.TraceTransitStage(),
        s.WriteTransitSegmentsStage(),
        s.BuildZoneTablesStage(),
        s.WriteZoneFilesStage(),
        s.BuildHeadwaysStage(),
        s.WriteHeadwaysStage(),
        s.BuildTransitStopsStage(),
        s.WriteTransitStopsStage(),
        s.ComputeBikeSlopeStage(),
        s.FinalizeLinksStage(),
        s.WritePeriodShapefilesStage(),
        s.LoadEmmePeriodStage(),
        s.ExportBuildFilesStage(),
    ]
    return run_stages, period_stages


def default_pipeline():
    """A Pipeline with the default stage lists (RUN_STAGES, PERIOD_STAGES)."""
    return Pipeline(__getattr__("RUN_STAGES"), __getattr__("PERIOD_STAGES"))


def __getattr__(name):
    if name in ("RUN_STAGES", "PERIOD_STAGES"):
        run_stages, period_stages = _default_stage_lists()
        globals().update(RUN_STAGES=run_stages, PERIOD_STAGES=period_stages)
        return globals()[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
