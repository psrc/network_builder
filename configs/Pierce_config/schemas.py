"""This implementation's schemas (config.yaml schema_file); the package's
are used for every table not declared here. See
network_builder/schemas/custom.py.

Pierce edges have bike facilities instead of bike types, Channelization
(add_channelization: Emme num_lanes = lanes + Channelization) and
Processing_x (the edges' Processing when the mode_attributes table, with
its own Processing, is merged in). A subclass cannot remove a column, so
the package's bike types are declared again as optional: checked only
when present, and the steps that read the IJ/JI and compared columns use
only the ones the edges have.
"""

from typing import Optional

from pandera.pandas import Field
from pandera.typing import Series

import network_builder.schemas as base
from network_builder.schemas.inputs import project_attr


class Edges(base.Edges):
    IJBikeType: Optional[Series[int]] = Field(description="Not used in Pierce (bike facilities instead)", nullable=False, metadata={"directional": True, "thin_compare": True})
    JIBikeType: Optional[Series[int]] = Field(description="Not used in Pierce (bike facilities instead)", nullable=False, metadata={"directional": True, "thin_compare": True})
    IJBikeFacility: Optional[Series[int]] = Field(description="IJ bike facility", nullable=False, metadata={"directional": True, "thin_compare": True})
    JIBikeFacility: Optional[Series[int]] = Field(description="JI bike facility", nullable=False, metadata={"directional": True, "thin_compare": True})
    Channelization: Optional[Series[float]] = Field(description="Extra lanes added in Emme when config.add_channelization", nullable=False, ge=0, metadata={"thin_compare": True})
    Processing_x: Optional[Series[int]] = Field(description="Processing code of the edge, when mode_attributes also has one", nullable=False, metadata={"thin_compare": True})


# The stages after Edges, declared again so that they inherit this Edges.
class ScenarioEdges(Edges, base.ScenarioEdges):
    pass


class ThinnedEdges(ScenarioEdges, base.ThinnedEdges):
    pass


class HOVFlaggedEdges(ThinnedEdges, base.HOVFlaggedEdges):
    pass


class HOVEdges(HOVFlaggedEdges, base.HOVEdges):
    pass


class TransRefEdges(Edges, base.TransRefEdges):
    pass


class ProjectRoutes(base.ProjectRoutes):
    """Projects set the bike facilities rather than the bike types."""

    IJBikeType: Optional[Series[float]] = project_attr()
    JIBikeType: Optional[Series[float]] = project_attr()
    IJBikeFacility: Optional[Series[float]] = project_attr()
    JIBikeFacility: Optional[Series[float]] = project_attr()
