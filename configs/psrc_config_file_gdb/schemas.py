"""This implementation's schemas (config.yaml schema_file); the package's
are used for every table not declared here. See
network_builder/schemas/custom.py.

The edges have the package's columns plus Processing_x: the edges'
Processing when the mode_attributes table, with its own Processing, is
merged in.
"""

from typing import Optional

from pandera.pandas import Field
from pandera.typing import Series

import network_builder.schemas as base


class Edges(base.Edges):
    Processing: Optional[Series[int]] = Field(description="Processing code; these edges have Processing_x instead", nullable=False, metadata={"directional": False, "thin_compare": True})
    Processing_x: Optional[Series[int]] = Field(
        description="Processing code of the edge, when mode_attributes also has one",
        nullable=False,
        metadata={"thin_compare": True},
    )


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
