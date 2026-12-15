"""Where a join reads from: flattened names, the source-layer view, no Unity Catalog source.

Three defects of one run on a large model, with made-up names:

* ``unflatten_tables`` rebuilt ``main.test.prod__md__dim_company`` into ``prod.md.dim_company``,
  a name the target workspace does not have; now only a name known to exist is rebuilt;
* in read mode a join that names its table under another namespace
  (``<target>.cat__sch__x_mapping``) read that name instead of the dimension's view;
* a dimension with no Unity Catalog source (a SharePoint sheet) was still joined.
"""

import json
from pathlib import Path

import yaml

from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.source_layer_binding import (
    same_leaf_join_target,
)
from src.services.tools.metric_view_utils.sql_post_processor import SqlPostProcessor
from src.services.tools.metric_view_utils.table_unflatten import (
    UnflattenPolicy,
    rebuilt_name,
)
from src.services.tools.metric_view_utils.unresolvable_joins import (
    sourceless_leaves,
    unresolvable_reason,
)

CAT, SCH = "tgt", "ucmv"
MEASURES = [
    {
        "measure_name": "Total Amount",
        "dax_expression": "SUM(Fact_Sales[amount])",
        "original_name": "Total Amount",
        "proposed_allocation": "Fact_Sales",
    },
    {
        "measure_name": "Amount North",
        "dax_expression": 'CALCULATE(SUM(Fact_Sales[amount]), Dim_Region[region] = "North")',
        "original_name": "Amount North",
        "proposed_allocation": "Fact_Sales",
    },
]
FACT = {
    "table_name": "Fact_Sales",
    "transpiled_sql": (
        "SELECT company_code, x_code, region_code, SUM(amount) AS amount "
        "FROM main.test.shop__fin__sales GROUP BY company_code, x_code, region_code"
    ),
    "validation_passed": "Yes",
}
COMPANY = {
    "table_name": "Dim_Company",
    "transpiled_sql": "SELECT company_code, company_name FROM main.test.prod__md__dim_company",
    "validation_passed": "Yes",
}
DIM_X = {
    "table_name": "Dim_X",
    "transpiled_sql": "SELECT x_code, x_name FROM test.cat__sch__x_mapping",
    "validation_passed": "Yes",
}
REGION = {
    "table_name": "Dim_Region",
    "mquery": (
        'let Source = SharePoint.Files("https://example.com/sites/shop"), '
        'f = Source{[Name="regions.xlsx"]}[Content], wb = Excel.Workbook(f), '
        'Sheet1_Sheet = wb{[Item="Sheet1",Kind="Sheet"]}[Data] in Sheet1_Sheet'
    ),
    "validation_passed": "Yes",
}


def _jk(**extra) -> dict:
    jkm = {
        "Dim_Company": {
            "alias": "dim_company",
            "join_key": "company_code",
            "dim_key": "company_code",
            "dim_columns": [{"name": "company_name", "expr": "company_name"}],
        },
        "Dim_X": {
            "alias": "dim_x",
            "join_key": "x_code",
            "dim_key": "x_code",
            "dim_columns": [{"name": "x_name", "expr": "x_name"}],
        },
        "Dim_Region": {
            "alias": "dim_region",
            "join_key": "region_code",
            "dim_key": "region_code",
            "dim_columns": [{"name": "region", "expr": "region"}],
        },
    }
    for dim, values in extra.items():
        jkm[dim] = {**jkm[dim], **values}
    return jkm


def _run(
    config: dict, *, tables=(FACT, COMPANY), unflatten=False
) -> MetricViewPipeline:
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in MEASURES],
        mquery_tables=MQueryParser().parse_json(list(tables)),
        config={"join_key_map": _jk(), **config},
        unflatten_tables=unflatten,
    )
    pipeline.run()
    return pipeline


def _joins(pipeline: MetricViewPipeline) -> dict[str, str]:
    doc = yaml.safe_load(pipeline.emit_all_yaml(catalog=CAT, schema=SCH)["Fact_Sales"])
    return {j["name"]: j["source"] for j in doc.get("joins", [])}


# ── 1. unflatten_tables ──────────────────────────────────────────────────────


class TestRebuiltName:
    def test_a_folded_three_part_leaf_is_rebuilt(self):
        assert rebuilt_name("main.test.prod__md__dim_company") == "prod.md.dim_company"
        assert rebuilt_name("test.prod__md__dim_company") == "prod.md.dim_company"

    def test_other_names_are_none(self):
        assert rebuilt_name("main.test.dim__company") is None  # two parts only
        assert rebuilt_name("main.test.dim_company") is None
        assert rebuilt_name("(SELECT * FROM main.test.a__b__c)") is None


class TestUnflattenPolicy:
    def test_off_changes_nothing(self):
        policy = UnflattenPolicy.from_inputs(
            False, {"known_tables": ["prod.md.dim_company"]}
        )
        assert policy.rebuild("main.test.prod__md__dim_company") == (
            "main.test.prod__md__dim_company"
        )

    def test_on_keeps_a_name_not_known_to_exist_and_records_it(self):
        policy = UnflattenPolicy.from_inputs(True, {})
        assert policy.rebuild("main.test.prod__md__dim_company") == (
            "main.test.prod__md__dim_company"
        )
        [kept] = policy.report()
        assert kept["rebuilt"] == "prod.md.dim_company"
        assert "known_tables" in kept["reason"]

    def test_on_rebuilds_a_known_table_case_and_quotes_ignored(self):
        policy = UnflattenPolicy.from_inputs(
            True, {"known_tables": ["`PROD`.`md`.`Dim_Company`"]}
        )
        assert (
            policy.rebuild("main.test.prod__md__dim_company") == "prod.md.dim_company"
        )
        assert policy.report() == []

    def test_on_rebuilds_when_the_flattening_came_from_the_source_layer(self):
        policy = UnflattenPolicy.from_inputs(
            True, {"flattened_by_source_layer": "true"}
        )
        assert (
            policy.rebuild("main.test.prod__md__dim_company") == "prod.md.dim_company"
        )

    def test_sql_post_processor_rebuilds_only_known_tables(self):
        sql = (
            "SELECT * FROM main.test.prod__md__dim_company "
            "JOIN main.test.prod__md__dim_plant ON 1 = 1"
        )
        policy = UnflattenPolicy.from_inputs(
            True, {"known_tables": ["prod.md.dim_plant"]}
        )
        out = SqlPostProcessor(unflatten_tables=True, unflatten_policy=policy).process(
            sql
        )
        assert "main.test.prod__md__dim_company" in out
        assert "prod.md.dim_plant" in out
        # The flag alone, without a policy, rebuilds nothing.
        bare = SqlPostProcessor(unflatten_tables=True).process(sql)
        assert "prod.md.dim_plant" not in bare


class TestUnflattenInThePipeline:
    def test_the_join_keeps_the_flattened_name_and_says_why(self):
        pipeline = _run({}, unflatten=True)
        assert _joins(pipeline)["dim_company"] == "main.test.prod__md__dim_company"
        kept = pipeline.get_results()["limitations"]["unflatten_kept"]
        assert {k["name"] for k in kept} >= {"main.test.prod__md__dim_company"}

    def test_a_known_table_is_rebuilt(self):
        pipeline = _run({"known_tables": ["prod.md.dim_company"]}, unflatten=True)
        assert _joins(pipeline)["dim_company"] == "prod.md.dim_company"

    def test_read_mode_still_binds_the_source_view(self):
        pipeline = _run({"read_from_source_layer": True}, unflatten=True)
        assert _joins(pipeline)["dim_company"] == "tgt.ucmv.src_dim_company"


def test_the_scaffold_default_is_off():
    root = Path(__file__).resolve().parents[7]
    crew = json.loads(
        (root / "src/docs/examples/crew_uc_metric_view_generator.json").read_text()
    )
    configs = [
        n["data"]["tool_configs"]["UC Metric View Generator"]
        for n in crew["nodes"]
        if "UC Metric View Generator" in (n.get("data", {}).get("tool_configs") or {})
    ]
    assert configs and all(c.get("unflatten_tables") is False for c in configs)
    scaffold = (root / "packaging/kasal/sdk/templates/kasal.yml").read_text()
    runs = yaml.safe_load(scaffold)["runs"]
    for run in ("generate", "benchmark"):
        tool = runs[run]["tool_configs"]["UC Metric View Generator"]
        assert tool["unflatten_tables"] is False


# ── 2. a join under another namespace binds the dimension's source view ───────


class TestSameLeafJoinTarget:
    RAW = {"Dim_X": "test.cat__sch__x_mapping", "Fact_Sales": "main.test.sales"}
    VIEWS = {"Dim_X": "tgt.ucmv.src_dim_x", "Fact_Sales": "tgt.ucmv.src_fact_sales"}

    def test_the_leaf_finds_the_table(self):
        assert (
            same_leaf_join_target("tgt.ucmv.cat__sch__x_mapping", self.RAW, self.VIEWS)
            == "Dim_X"
        )

    def test_the_alias_decides_and_a_wrong_alias_gives_nothing(self):
        assert (
            same_leaf_join_target(
                "tgt.ucmv.cat__sch__x_mapping", self.RAW, self.VIEWS, "Dim_X"
            )
            == "Dim_X"
        )
        assert (
            same_leaf_join_target(
                "tgt.ucmv.cat__sch__x_mapping", self.RAW, self.VIEWS, "Dim_Other"
            )
            is None
        )

    def test_inline_sql_and_tables_without_a_view_give_nothing(self):
        assert same_leaf_join_target("(SELECT 1)", self.RAW, self.VIEWS) is None
        assert (
            same_leaf_join_target("tgt.ucmv.cat__sch__x_mapping", self.RAW, {}) is None
        )


def test_read_mode_binds_the_dimension_view_although_the_join_names_the_table():
    pipeline = MetricViewPipeline(
        mapping=[dict(m) for m in MEASURES],
        mquery_tables=MQueryParser().parse_json([FACT, DIM_X]),
        config={
            "join_key_map": _jk(Dim_X={"source_table": "tgt.ucmv.cat__sch__x_mapping"}),
            "read_from_source_layer": True,
            "source_layer_materialized": False,
        },
    )
    pipeline.run()
    assert _joins(pipeline)["dim_x"] == "tgt.ucmv.src_dim_x"


# ── 3. no Unity Catalog source: no join, a gap with the measures ──────────────


class TestUnresolvableReason:
    PLACEHOLDERS = {"dim_region": "Dim_Region"}

    def _reason(self, source, **kw):
        return unresolvable_reason(
            source, namespace="tgt.ucmv", placeholders=self.PLACEHOLDERS, **kw
        )

    def test_a_bare_name_is_no_uc_table(self):
        assert "not a catalog.schema.table" in self._reason("Sheet1")

    def test_the_placeholder_of_a_sourceless_table_is_none(self):
        assert "placeholder" in self._reason("tgt.ucmv.dim_region")

    def test_real_tables_inline_sql_views_and_known_tables_are_kept(self):
        assert self._reason("main.test.dim_company") == ""
        assert self._reason("(SELECT * FROM main.test.region)") == ""
        assert self._reason("tgt.ucmv.dim_region", views=["tgt.ucmv.dim_region"]) == ""
        assert self._reason("Sheet1", known_tables=["sheet1"]) == ""

    def test_sourceless_leaves_lists_tables_without_a_physical_source(self):
        tables = MQueryParser().parse_json([FACT, COMPANY])
        leaves = sourceless_leaves(tables, _jk())
        assert "dim_region" in leaves and "dim_company" not in leaves


class TestNoUcSourceInThePipeline:
    def test_the_sheet_dimension_is_not_joined_and_is_reported(self):
        pipeline = _run({}, tables=(FACT, COMPANY, REGION))
        joins = _joins(pipeline)
        assert "dim_region" not in joins and "dim_company" in joins
        gaps = pipeline.get_results()["limitations"]["dropped_dimension_joins"]
        [gap] = [g for g in gaps if g["dimension"] == "Dim_Region"]
        assert "no physical source table" in gap["reason"]
        assert gap["measures"] == ["Amount North"]
        report = pipeline.get_results()["migration_report"]
        assert "Dim_Region" in report and "Amount North" in report

    def test_a_bare_sheet_name_from_the_config_is_not_joined(self):
        pipeline = MetricViewPipeline(
            mapping=[dict(m) for m in MEASURES],
            mquery_tables=MQueryParser().parse_json([FACT, COMPANY, REGION]),
            config={"join_key_map": _jk(Dim_Region={"source_table": "Sheet1"})},
        )
        pipeline.run()
        assert "dim_region" not in _joins(pipeline)
        sql = pipeline.emit_all_sql(catalog=CAT, schema=SCH)["Fact_Sales"]
        assert "dim_region" not in sql
        gaps = pipeline.get_results()["limitations"]["dropped_dimension_joins"]
        [gap] = [g for g in gaps if g["dimension"] == "Dim_Region"]
        assert "no Unity Catalog source" in gap["reason"]
        assert gap["measures"] == ["Amount North"]

    def test_read_mode_drops_it_too(self):
        pipeline = _run(
            {"read_from_source_layer": True}, tables=(FACT, COMPANY, REGION)
        )
        joins = _joins(pipeline)
        assert "dim_region" not in joins
        assert joins["dim_company"] == "tgt.ucmv.src_dim_company"

    def test_a_loaded_table_listed_in_known_tables_is_joined(self):
        pipeline = MetricViewPipeline(
            mapping=[dict(m) for m in MEASURES],
            mquery_tables=MQueryParser().parse_json([FACT, COMPANY, REGION]),
            config={
                "join_key_map": _jk(Dim_Region={"source_table": "Sheet1"}),
                "known_tables": ["tgt.ucmv.dim_region"],
            },
        )
        pipeline.run()
        assert _joins(pipeline)["dim_region"] == "tgt.ucmv.dim_region"

    def test_a_second_emit_reports_the_gap_once(self):
        pipeline = _run({}, tables=(FACT, COMPANY, REGION))
        pipeline.emit_all_yaml(catalog=CAT, schema=SCH)
        pipeline.emit_all_yaml(catalog=CAT, schema=SCH)
        gaps = pipeline.get_results()["limitations"]["dropped_dimension_joins"]
        assert len([g for g in gaps if g["dimension"] == "Dim_Region"]) == 1
