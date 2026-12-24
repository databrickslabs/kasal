"""The deployer's contract with the source-layer deploy: a deployer is recognised by the session it
opens, not by its class, and the shared pieces are importable from their leaf modules.
"""

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.metric_view_deployer_utils.deployer_contract import (
    LayerDeployer,
    _RunOptions,
)
from src.services.tools.metric_view_deployer_utils.target_schema import (
    ensure_target_schema,
)


class _SessionOnly:
    """A deployer that is not a MetricViewDeployerTool but opens a session the same way."""

    def _open_session(self, opts):
        return None, "no warehouse in this test"


class _NoSession:
    pass


def test_the_real_deployer_satisfies_the_layer_contract():
    assert isinstance(MetricViewDeployerTool(), LayerDeployer)


def test_an_object_that_opens_a_session_satisfies_the_contract():
    assert isinstance(_SessionOnly(), LayerDeployer)


def test_an_object_without_a_session_does_not():
    assert not isinstance(_NoSession(), LayerDeployer)


def test_run_options_expose_the_source_layer_base():
    opts = _RunOptions(
        catalog="cat",
        schema="sch",
        host_override="https://example.com",
        warehouse_id="wh",
        preserve_grants=False,
        group_by=None,
        timing=False,
        slow_s=5.0,
    )
    assert opts.deploy_base() == {
        "catalog": "cat",
        "schema_name": "sch",
        "databricks_host": "https://example.com",
        "warehouse_id": "wh",
    }


def test_ensure_target_schema_issues_one_create_statement():
    sent: list[str] = []

    def runner(sql):
        sent.append(sql)
        return {"success": True}

    ensure_target_schema(runner, "cat", "sch")
    assert sent == ["CREATE SCHEMA IF NOT EXISTS cat.sch"]
