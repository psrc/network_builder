"""A transit line Emme refuses stops the build with an error (exit 1), not exit 0."""

import logging
import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("geopandas")  # before the Emme modules
pytest.importorskip("inro.emme")

from network_builder.core.emme_utilities import EmmeNetwork  # noqa: E402
from network_builder.pipeline import BuildError  # noqa: E402


class RefusingNetwork:
    def create_transit_line(self, line_id, vehicle, nodes):
        raise RuntimeError("node 123 does not exist")


def emme_network():
    net = EmmeNetwork.__new__(EmmeNetwork)  # no Emme project needed
    net.time_period = "AM"
    net._logger = logging.getLogger("test_emme_errors")
    return net


def test_failed_transit_line_raises_build_error():
    line = SimpleNamespace(LineID=7, VehicleType=1)
    with pytest.raises(BuildError, match="transit line 7 for the AM time period: node 123"):
        emme_network()._create_transit_line(RefusingNetwork(), line, [1, 2])


def test_build_error_exits_with_code_1(monkeypatch):
    from network_builder.cli import run as run_cmd

    class FailingPipeline:
        checkpoints = None
        save_checkpoints = False
        run_stages = period_stages = []

        def stage(self, name):
            return name

        def run(self, ctx, **kwargs):
            raise BuildError("Failed to create transit line 7")

    config = SimpleNamespace(save_checkpoints=False, time_periods=["AM"], debug_mutation_check=False)
    ctx = SimpleNamespace(logger=logging.getLogger("test_emme_errors"))
    monkeypatch.setattr(run_cmd, "load_config", lambda d, schema=None: config)
    monkeypatch.setattr(run_cmd, "default_pipeline", FailingPipeline)
    monkeypatch.setattr(run_cmd, "build_context", lambda *a, **k: ctx)
    with pytest.raises(SystemExit) as exc:
        run_cmd.build_network("configs")
    assert exc.value.code == 1
