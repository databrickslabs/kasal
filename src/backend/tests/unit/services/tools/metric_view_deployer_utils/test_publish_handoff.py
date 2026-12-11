"""The optional "ready to publish to Power BI" section: pure, guidance only."""

from src.services.tools.metric_view_deployer_utils.inspection import deploy_output
from src.services.tools.metric_view_deployer_utils.publish_handoff import (
    handoff_section,
    is_on,
)

SALES = "version: 0.1\nsource: a.b.sales\ndimensions:\n  - name: region\n    expr: region\nmeasures:\n  - name: revenue\n    expr: SUM(amount)\n"
RETURNS = SALES.replace("a.b.sales", "a.b.returns")
NO_DIMENSION = "version: 0.1\nsource: a.b.kpi\nmeasures:\n  - name: row_count\n    expr: COUNT(1)\n"


def _deployed(name: str, **extra) -> dict:
    return {"status": "deployed", "view_name": f"main.gold.{name}", **extra}


def test_is_on_accepts_a_boolean_or_the_word():
    assert is_on(True) and is_on("true") and is_on(" Yes ")
    assert not is_on(None) and not is_on(False) and not is_on("false") and not is_on(1)


def test_only_deployed_views_with_a_dimension_are_ready():
    results = {
        "sales": _deployed("sales"),
        "kpi": _deployed("kpi"),
        "broken": {"status": "error", "view_name": "main.gold.broken"},
        "partial": {"status": "deployed_incomplete", "view_name": "main.gold.partial"},
    }
    specs = {"sales": SALES, "kpi": NO_DIMENSION, "broken": SALES, "partial": SALES}
    section = handoff_section(results, specs)
    assert section["ready"] == ["main.gold.sales"]
    reasons = {row["view_name"]: row["reason"] for row in section["not_ready"]}
    assert reasons["main.gold.broken"] == "status error"
    assert reasons["main.gold.partial"] == "status deployed_incomplete"
    assert reasons["main.gold.kpi"].startswith("no dimension")
    assert "shared_measure_names" not in section


def test_a_view_whose_only_dimensions_were_kept_from_the_deployed_view_is_ready():
    results = {"kpi": _deployed("kpi", external_dimensions={"kept": ["region"]})}
    assert handoff_section(results, {"kpi": NO_DIMENSION})["ready"] == ["main.gold.kpi"]


def test_measure_names_shared_by_ready_views_are_listed():
    results = {"sales": _deployed("sales"), "returns": _deployed("returns")}
    section = handoff_section(results, {"sales": SALES, "returns": RETURNS})
    assert section["shared_measure_names"] == ["revenue"]


def test_the_text_names_no_address_and_says_kasal_calls_nothing():
    section = handoff_section({"sales": _deployed("sales")}, {"sales": SALES})
    text = section["next_step"] + section["after_publishing"]
    assert "://" not in text and "www." not in text
    assert "found no public API" in section["next_step"]
    assert section["guidance_only"] is True


def test_the_section_is_in_the_output_only_when_the_setting_is_on():
    results = {"sales": _deployed("sales")}
    specs = {"sales": SALES}
    assert "power_bi_publish_handoff" not in deploy_output(results, False, specs)
    assert "power_bi_publish_handoff" not in deploy_output(results, False, specs, "no")
    assert "power_bi_publish_handoff" not in deploy_output(results, True, specs, True)
    assert "power_bi_publish_handoff" in deploy_output(results, False, specs, True)
