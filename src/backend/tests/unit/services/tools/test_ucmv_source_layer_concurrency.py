"""The source layer is created level by level, the views of one level side by side.

A live deploy created 49 materialized views one after another, 35-40 s each, and the 30-minute
run limit of the template ended it before the metric views. The views of one dependency level
read none of each other, so they are created at once (``source_layer_concurrency``, default 4);
a view is still created only after every view it reads exists."""

import threading
import time
from unittest.mock import patch

from src.services.tools.metric_view_deployer_tool import MetricViewDeployerTool
from src.services.tools.ucmv_recon_source_layer import (
    DEFAULT_CONCURRENCY,
    deploy_source_layer,
    layer_concurrency,
)
from src.services.tools.ucmv_source_layer_utils.deploy_order import (
    deploy_levels,
    deploy_order,
)


def _view(name: str, reads: str = "") -> dict:
    body = f"SELECT * FROM `cat`.`sch`.`{reads}`" if reads else "SELECT 1"
    return {
        "ddl": f"CREATE OR REPLACE VIEW `cat`.`sch`.`{name}` AS {body}",
        "error": None,
    }


DDL = {
    "A": _view("a"),
    "B": _view("b"),
    "C": _view("c"),
    "D": _view("d", reads="a"),
}
BASE = {"catalog": "cat", "schema_name": "sch", "warehouse_id": "wh"}


def test_levels_hold_views_that_read_none_of_each_other():
    views = {t: (f"`cat`.`sch`.`{t.lower()}`", e["ddl"]) for t, e in DDL.items()}
    assert deploy_levels(views) == [["A", "B", "C"], ["D"]]
    assert deploy_order(views) == ["A", "B", "C", "D"]


def test_concurrency_setting_is_bounded():
    assert layer_concurrency({}) == DEFAULT_CONCURRENCY
    assert layer_concurrency({"source_layer_concurrency": "1"}) == 1
    assert layer_concurrency({"source_layer_concurrency": 99}) == 8
    assert layer_concurrency({"source_layer_concurrency": 0}) == 1
    assert layer_concurrency({"source_layer_concurrency": "x"}) == DEFAULT_CONCURRENCY


def _session(log, active, peak, lock):
    def runner(sql):
        if not sql.startswith("CREATE OR REPLACE VIEW"):
            return {"success": True}
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(0.05)
        with lock:
            active[0] -= 1
            log.append(sql.split("`sch`.`")[1].split("`")[0])
        return {"success": True}

    return lambda self, opts: (runner, None)


def _deploy(base):
    log, active, peak, lock = [], [0], [0], threading.Lock()
    with patch.object(
        MetricViewDeployerTool, "_open_session", _session(log, active, peak, lock)
    ):
        report = deploy_source_layer(MetricViewDeployerTool(), DDL, base)
    return report, log, peak[0]


def test_one_level_is_created_side_by_side_and_dependants_after_it():
    report, log, peak = _deploy(BASE)
    assert peak > 1
    assert log[-1] == "d"  # created after a, which it reads
    assert report["deployed"] == ["A", "B", "C", "D"]  # reported in dependency order
    assert report["failures"] == {}


def test_concurrency_one_creates_them_one_by_one():
    report, log, peak = _deploy({**BASE, "source_layer_concurrency": 1})
    assert peak == 1
    assert log == ["a", "b", "c", "d"]
    assert report["deployed"] == ["A", "B", "C", "D"]
