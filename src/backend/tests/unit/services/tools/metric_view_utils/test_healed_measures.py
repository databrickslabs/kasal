"""A measure deploy healing removed is reported with the heal reason, never as covered.

The defect: ``Plant Cost`` was allocated to Fact_Cost (primary) and Dim_Plant (secondary). Its
SQL on Fact_Cost failed at deploy and healing removed it; the review list still showed the
secondary entry's "Covered on primary table (secondary allocation)", so the measure looked
placed while it was in no deployed view. Made-up names.
"""

from __future__ import annotations

from src.services.tools.metric_view_utils.reconciliation.healed_measures import (
    REMOVED_KEY,
    healed_by_name,
    with_heal_reasons,
)
from src.services.tools.metric_view_utils.reconciliation.review_list import (
    build_review_list,
    review_overview,
    with_review,
)

COST_VIEW = """version: '1.1'
source: cat.sch.fact_cost
measures:
  - name: cost
    expr: SUM(source.cost)
"""
HEAL_NOTE = (
    "measure plant_cost (error: [PARSE_SYNTAX_ERROR] Syntax error at or near 'FILTER')"
)


def _output(still_on_other_view: bool = False) -> dict:
    other = (
        "version: '1.1'\nsource: cat.sch.dim_plant\nmeasures:\n"
        "  - name: plant_cost\n    expr: SUM(source.cost)\n"
    )
    return {
        "yaml": {
            "Fact_Cost": COST_VIEW,
            **({"Dim_Plant": other} if still_on_other_view else {}),
        },
        "resolved_measures_by_table": {
            "Fact_Cost": [
                {
                    "measure_name": "cost",
                    "original_name": "Cost",
                    "dax_expression": "x",
                },
                {
                    "measure_name": "plant_cost",
                    "original_name": "Plant Cost",
                    "dax_expression": "x",
                },
            ],
            **(
                {
                    "Dim_Plant": [
                        {
                            "measure_name": "plant_cost",
                            "original_name": "Plant Cost",
                            "dax_expression": "x",
                        }
                    ]
                }
                if still_on_other_view
                else {}
            ),
        },
        "cycles": [{"deploy_healed": {"Fact_Cost": [HEAL_NOTE]}}],
        "untranslatable_items": [
            {
                "table_key": "Dim_Plant",
                "original_name": "Plant Cost",
                "skip_reason": "Covered on primary table (secondary allocation)",
            },
            {
                "table_key": "Fact_Cost",
                "original_name": "Other",
                "skip_reason": "RANKX has no metric-view expression",
            },
        ],
    }


def test_the_secondary_entry_carries_the_heal_reason():
    items = {i["original_name"]: i for i in with_heal_reasons(_output())}
    plant = items["Plant Cost"]
    assert "Covered on primary" not in plant["skip_reason"]
    assert "removed on deploy from Fact_Cost, not deployed" in plant["skip_reason"]
    assert "PARSE_SYNTAX_ERROR" in plant["skip_reason"]
    assert plant[REMOVED_KEY] == "Fact_Cost"
    assert items["Other"]["skip_reason"] == "RANKX has no metric-view expression"


def test_the_review_list_counts_it_once_as_removed_on_deploy():
    rows = build_review_list(_output(), bar=90)
    plant = [r for r in rows if r["measure"] in ("plant_cost", "Plant Cost")]
    by_status = {r["status"]: r for r in plant}
    assert by_status["removed_on_deploy"]["power_bi"] == "Plant Cost"
    assert by_status["not_translated"]["scope"] == "counted_elsewhere"
    assert "PARSE_SYNTAX_ERROR" in by_status["not_translated"]["reason"]
    assert not any("Covered on primary" in str(r["reason"]) for r in plant)
    lost = review_overview(rows)
    assert "Covered on primary" not in str(lost)


def test_the_answer_carries_the_heal_reason_too():
    answer = with_review(_output())
    [plant] = [
        i for i in answer["untranslatable_items"] if i["original_name"] == "Plant Cost"
    ]
    assert plant[REMOVED_KEY] == "Fact_Cost"


def test_a_measure_still_in_another_deployed_view_is_not_rewritten():
    assert healed_by_name(_output(still_on_other_view=True)) == {}
    items = with_heal_reasons(_output(still_on_other_view=True))
    assert items[0]["skip_reason"].startswith("Covered on primary table")


def test_without_healing_nothing_changes():
    output = {**_output(), "cycles": []}
    assert with_heal_reasons(output) == output["untranslatable_items"]
