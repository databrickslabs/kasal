"""Fixtures for the MLflowEvaluationRunner suites."""

from unittest.mock import patch

import pytest


@pytest.fixture(autouse=True)
def no_real_judge_bridge():
    """Keep the real judge bridge out of these runs.

    mlflow is a Mock here, but ``judging(route)`` installs the bridge on
    mlflow's REAL adapter modules. Those imports only resolved when an earlier
    test had already loaded them, so the suite passed in one order and failed
    in another (and the bridge leaked onto the real modules).
    """
    with patch("src.services.prompt_optimization.builtin_judges.bridge.install_bridge"):
        yield
