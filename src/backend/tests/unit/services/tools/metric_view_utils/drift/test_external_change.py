"""Dimensions added to a deployed metric view outside Kasal: the class, and the merge."""

import yaml

from src.services.tools.metric_view_utils.drift.external_change import (
    DRIFT,
    EXTERNAL_ADDITIVE,
    UNCHANGED,
    classify_external_change,
    merge_dimensions,
    plan_redeploy,
)

KASAL = """version: 0.1
source: main.sales.orders
joins:
  - name: customer
    source: main.sales.customers
    on: source.customer_id = customer.id
filter: status = 'closed'
dimensions:
  - name: region
    expr: region
  - name: order_month
    expr: DATE_TRUNC('MONTH', order_date)
measures:
  - name: total_revenue
    expr: SUM(amount)
    comment: "PBI: Total Revenue"
  - name: order_count
    expr: COUNT(1)
"""

ADDED = [
    {"name": "customer_segment", "expr": "customer.segment"},
    {"name": "customer_country", "expr": "customer.country", "comment": "added"},
]


def _spec(text: str = KASAL) -> dict:
    return yaml.safe_load(text)


def _deployed(**changes) -> dict:
    spec = _spec()
    spec["dimensions"] = spec["dimensions"] + [dict(d) for d in ADDED]
    spec.update(changes)
    return spec


class TestClassify:
    def test_identical_definitions_are_unchanged(self):
        change = classify_external_change(_spec(), _spec())
        assert change.status == UNCHANGED
        assert not change.additive

    def test_added_dimensions_only_is_an_external_additive_change(self):
        change = classify_external_change(_spec(), _deployed())
        assert change.status == EXTERNAL_ADDITIVE
        assert change.additive
        assert change.added_dimensions == ["customer_segment", "customer_country"]
        assert change.other_differences == []

    def test_reformatted_expression_is_still_additive(self):
        deployed = _deployed()
        deployed["measures"][0]["expr"] = "SUM(amount)\n"
        assert classify_external_change(_spec(), deployed).additive

    def test_added_dimension_plus_a_measure_change_is_drift(self):
        deployed = _deployed()
        deployed["measures"][0]["expr"] = "SUM(net_amount)"
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.added_dimensions == ["customer_segment", "customer_country"]
        assert change.other_differences == ["measure total_revenue (expr)"]

    def test_added_dimension_plus_an_added_measure_is_drift(self):
        deployed = _deployed()
        deployed["measures"].append({"name": "avg_amount", "expr": "AVG(amount)"})
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.other_differences == ["measure avg_amount (only deployed)"]

    def test_added_dimension_plus_a_removed_measure_is_drift(self):
        deployed = _deployed()
        deployed["measures"].pop()
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.other_differences == ["measure order_count (missing)"]

    def test_a_removed_dimension_is_drift(self):
        deployed = _spec()
        deployed["dimensions"].pop()
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.added_dimensions == []
        assert change.other_differences == ["dimension order_month (missing)"]

    def test_added_dimension_plus_a_removed_dimension_is_drift(self):
        deployed = _deployed()
        deployed["dimensions"].pop(0)
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.other_differences == ["dimension region (missing)"]

    def test_a_dimension_whose_expression_changed_is_drift(self):
        deployed = _deployed()
        deployed["dimensions"][0]["expr"] = "UPPER(region)"
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert change.other_differences == ["dimension region (expr)"]

    def test_a_dimension_whose_comment_changed_is_drift(self):
        deployed = _deployed()
        deployed["dimensions"][0]["comment"] = "edited"
        assert classify_external_change(_spec(), deployed).status == DRIFT

    def test_a_renamed_dimension_is_drift_even_when_only_the_case_differs(self):
        deployed = _spec()
        deployed["dimensions"][0]["name"] = "Region"
        change = classify_external_change(_spec(), deployed)
        assert change.status == DRIFT
        assert "dimension region (missing)" in change.other_differences

    def test_a_changed_source_join_or_filter_is_drift(self):
        for key, value in (
            ("source", "main.sales.orders_v2"),
            ("joins", []),
            ("filter", "status = 'open'"),
        ):
            change = classify_external_change(_spec(), _deployed(**{key: value}))
            assert change.status == DRIFT, key
            assert change.other_differences == [key]


class TestPlanRedeploy:
    def test_nothing_to_keep_when_the_deployed_view_has_no_extra_dimension(self):
        plan = plan_redeploy(_spec(), _spec())
        assert plan.deployed_only == []
        assert plan.keep == []
        assert plan.proven is False

    def test_added_dimensions_are_kept_as_the_deployed_view_defines_them(self):
        plan = plan_redeploy(_spec(), _deployed())
        assert plan.deployed_only == ["customer_segment", "customer_country"]
        assert plan.keep == ADDED
        assert plan.collisions == []
        assert plan.proven is True

    def test_a_yaml_that_also_changed_leaves_the_provenance_unproven(self):
        repo = _spec()
        repo["measures"][0]["expr"] = "SUM(net_amount)"
        plan = plan_redeploy(repo, _deployed())
        assert [d["name"] for d in plan.keep] == [
            "customer_segment",
            "customer_country",
        ]
        assert plan.proven is False

    def test_a_name_the_yaml_uses_in_another_case_collides_and_is_not_kept(self):
        repo = _spec()
        repo["dimensions"].append({"name": "Customer_Segment", "expr": "seg"})
        plan = plan_redeploy(repo, _deployed())
        assert plan.collisions == ["customer_segment"]
        assert [d["name"] for d in plan.keep] == ["customer_country"]

    def test_a_name_the_yaml_uses_for_a_measure_collides(self):
        repo = _spec()
        repo["measures"].append({"name": "customer_country", "expr": "COUNT(1)"})
        plan = plan_redeploy(repo, _deployed())
        assert plan.collisions == ["customer_country"]
        assert [d["name"] for d in plan.keep] == ["customer_segment"]

    def test_a_name_the_yaml_now_defines_itself_is_the_yamls_dimension(self):
        repo = _spec()
        repo["dimensions"].append({"name": "customer_segment", "expr": "seg"})
        plan = plan_redeploy(repo, _deployed())
        assert plan.deployed_only == ["customer_country"]
        assert plan.collisions == []


class TestMergeDimensions:
    def test_dimensions_are_appended_and_every_other_line_is_untouched(self):
        merged, problems = merge_dimensions(KASAL, ADDED)
        assert problems == []
        assert merged is not None
        kept_lines = [ln for ln in merged.split("\n") if ln in KASAL.split("\n")]
        assert kept_lines == KASAL.split("\n")
        spec = yaml.safe_load(merged)
        assert spec["dimensions"] == _spec()["dimensions"] + ADDED
        assert spec["measures"] == _spec()["measures"]
        assert spec["joins"] == _spec()["joins"]

    def test_comment_lines_of_the_yaml_survive(self):
        text = KASAL.replace("measures:", "# untranslated: margin_pct\nmeasures:")
        merged, problems = merge_dimensions(text, ADDED[:1])
        assert problems == []
        assert "# untranslated: margin_pct" in (merged or "")

    def test_items_at_column_zero_keep_their_indent(self):
        text = "version: 0.1\nsource: a.b.c\ndimensions:\n- name: region\n  expr: region\nmeasures:\n- name: n\n  expr: COUNT(1)\n"
        merged, problems = merge_dimensions(text, ADDED[:1])
        assert problems == []
        assert "\n- name: customer_segment\n" in (merged or "")

    def test_a_yaml_without_dimensions_gets_a_dimensions_block(self):
        text = (
            "version: 0.1\nsource: a.b.c\nmeasures:\n  - name: n\n    expr: COUNT(1)\n"
        )
        merged, problems = merge_dimensions(text, ADDED[:1])
        assert problems == []
        assert yaml.safe_load(merged or "")["dimensions"] == ADDED[:1]

    def test_no_dimensions_returns_the_text_unchanged(self):
        assert merge_dimensions(KASAL, []) == (KASAL, [])

    def test_a_merge_that_would_change_the_definition_is_refused(self):
        text = "version: 0.1\nsource: a.b.c\ndimensions: []\nmeasures:\n  - name: n\n    expr: COUNT(1)\n"
        merged, problems = merge_dimensions(text, ADDED[:1])
        assert merged is None
        assert problems
