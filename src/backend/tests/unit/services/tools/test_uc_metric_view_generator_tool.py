"""Tests for UCMetricViewGeneratorTool."""

import json

import pytest

from src.services.tools.uc_metric_view_generator_tool import UCMetricViewGeneratorTool


class TestUCMetricViewGeneratorTool:
    def test_initialization(self):
        tool = UCMetricViewGeneratorTool()
        assert tool.name == "UC Metric View Generator"

    def test_basic_generation(self):
        tool = UCMetricViewGeneratorTool()
        measures = [
            {
                "measure_name": "total_sales",
                "original_name": "Total Sales",
                "dax_expression": "SUM(fact_sales[amount])",
                "proposed_allocation": "fact_sales",
            }
        ]
        mquery = [
            {
                "table_name": "fact_sales",
                "transpiled_sql": "SELECT region, SUM(amount) AS amount FROM cat.sch.sales GROUP BY region",
                "validation_passed": "Yes",
            }
        ]
        result = tool._run(
            measures_json=json.dumps(measures),
            mquery_json=json.dumps(mquery),
            catalog="test_cat",
            schema_name="test_sch",
        )
        data = json.loads(result)
        assert "yaml" in data
        assert "sql" in data
        assert "stats" in data

    def test_empty_input(self):
        tool = UCMetricViewGeneratorTool()
        result = tool._run(measures_json="[]", mquery_json="[]")
        data = json.loads(result)
        assert data["stats"] == {} or isinstance(data["stats"], dict)

    def test_invalid_json(self):
        tool = UCMetricViewGeneratorTool()
        result = tool._run(measures_json="bad json")
        data = json.loads(result)
        assert "error" in data


# ===========================================================================
# Durable raw DAX persistence (conversion_history / Lakebase)
# ===========================================================================

import asyncio  # noqa: E402 - import follows module initialization
from contextlib import (  # noqa: E402 - import follows module initialization
    asynccontextmanager,
)
from types import SimpleNamespace  # noqa: E402 - import follows module initialization
from unittest.mock import (  # noqa: E402 - import follows module initialization
    AsyncMock,
    MagicMock,
    patch,
)


class TestBuildRawDaxExtract:
    """_build_raw_dax_extract collects full untruncated DAX per measure."""

    def test_collects_untruncated_dax(self):
        long_dax = "CALCULATE(SUM(fact[amount]), " + ("X" * 2000) + ")"
        measures = [
            {
                "measure_name": "total_sales",
                "original_name": "Total Sales",
                "dax_expression": long_dax,
                "proposed_allocation": "fact_sales",
            }
        ]
        extract = UCMetricViewGeneratorTool._build_raw_dax_extract(measures)
        assert len(extract) == 1
        assert extract[0]["dax_expression"] == long_dax
        assert len(extract[0]["dax_expression"]) > 500
        assert extract[0]["measure_name"] == "total_sales"
        assert extract[0]["proposed_allocation"] == "fact_sales"

    def test_multiple_measures(self):
        measures = [
            {"measure_name": "m1", "dax_expression": "SUM(a)"},
            {"measure_name": "m2", "dax_expression": "AVG(b)"},
        ]
        extract = UCMetricViewGeneratorTool._build_raw_dax_extract(measures)
        assert len(extract) == 2
        assert {e["measure_name"] for e in extract} == {"m1", "m2"}

    def test_non_list_returns_empty(self):
        assert UCMetricViewGeneratorTool._build_raw_dax_extract(None) == []
        assert UCMetricViewGeneratorTool._build_raw_dax_extract("not a list") == []

    def test_skips_non_dict_entries(self):
        extract = UCMetricViewGeneratorTool._build_raw_dax_extract(
            [{"measure_name": "ok", "dax_expression": "SUM(a)"}, "garbage", 42]
        )
        assert len(extract) == 1
        assert extract[0]["measure_name"] == "ok"

    def test_missing_dax_becomes_empty_string(self):
        extract = UCMetricViewGeneratorTool._build_raw_dax_extract(
            [{"measure_name": "m"}]
        )
        assert extract[0]["dax_expression"] == ""


class TestSaveDaxToConversionHistory:
    """_save_dax_to_conversion_history persists to conversion_history, fail-open."""

    def _run(self, coro):
        return asyncio.run(coro)

    def test_persists_record_with_raw_dax(self):
        tool = UCMetricViewGeneratorTool()
        raw_dax = [
            {
                "measure_name": "total_sales",
                "original_name": "Total Sales",
                "dax_expression": "SUM(fact[amount])",
                "proposed_allocation": "fact",
            }
        ]

        captured = {}
        mock_repo = MagicMock()
        mock_record = SimpleNamespace(id=7, group_id=None)

        async def _create(payload, *_a, **_k):
            # create_history receives a ConversionHistoryCreate model, not a dict.
            captured["data"] = (
                payload.model_dump() if hasattr(payload, "model_dump") else payload
            )
            return mock_record

        mock_repo.create_history = AsyncMock(side_effect=_create)
        mock_repo.session = MagicMock()
        mock_repo.session.commit = AsyncMock()

        @asynccontextmanager
        async def _repo_ctx(*_a, **_k):
            yield mock_repo

        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _repo_ctx,
        ):
            self._run(
                tool._save_dax_to_conversion_history(
                    raw_dax=raw_dax,
                    yaml_output={"v": "yaml"},
                    sql_output={"v": "sql"},
                    workspace_id="ws-1",
                    dataset_id="ds-1",
                    catalog="main",
                    schema="default",
                )
            )

        data = captured["data"]
        assert data["source_format"] == "powerbi_dax"
        assert data["target_format"] == "uc_metrics"
        assert data["input_data"]["dax_raw"] == raw_dax
        assert data["input_data"]["workspace_id"] == "ws-1"
        assert data["measure_count"] == 1
        # Mapping defaults to {} (never None) when omitted, like yaml/sql.
        assert data["output_data"]["pbi_ucmv_mapping"] == {}
        mock_repo.session.commit.assert_awaited_once()

    def test_persists_pbi_ucmv_mapping(self):
        """The PBI<->UCMV mapping draft lands in output_data so it is
        downloadable by execution_id, like yaml/sql."""
        tool = UCMetricViewGeneratorTool()
        captured = {}
        mock_repo = MagicMock()

        async def _create(payload, *_a, **_k):
            captured["data"] = (
                payload.model_dump() if hasattr(payload, "model_dump") else payload
            )
            return SimpleNamespace(id=9, group_id=None)

        mock_repo.create_history = AsyncMock(side_effect=_create)
        mock_repo.session = MagicMock()
        mock_repo.session.commit = AsyncMock()

        @asynccontextmanager
        async def _repo_ctx(*_a, **_k):
            yield mock_repo

        mapping = {
            "Fact_OTC": "measures:\n  - ucmv_measure: order_accuracy__pct\n",
            "Fact_NPS": "measures:\n  - ucmv_measure: nps_agg\n",
        }
        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _repo_ctx,
        ):
            self._run(
                tool._save_dax_to_conversion_history(
                    raw_dax=[],
                    yaml_output={"Fact_OTC": "version: '1.1'"},
                    sql_output={"Fact_OTC": "-- sql"},
                    workspace_id="ws",
                    dataset_id="ds",
                    catalog="main",
                    schema="default",
                    pbi_ucmv_mapping=mapping,
                )
            )

        assert captured["data"]["output_data"]["pbi_ucmv_mapping"] == mapping

    def test_json_mode_counts_views_not_zero(self):
        """JSON/flow mode: raw_dax empty but views generated → count = views, not 0.

        Regression: a successful JSON-mode run reported 'measure_count: 0' and
        'Generated UC metric views for 0 measure(s)', which read as a failure.
        """
        tool = UCMetricViewGeneratorTool()
        captured = {}
        mock_repo = MagicMock()

        def _capture(payload, *_a, **_k):
            captured["data"] = (
                payload.model_dump() if hasattr(payload, "model_dump") else payload
            )
            return SimpleNamespace(id=1, group_id=None)

        mock_repo.create_history = AsyncMock(side_effect=_capture)
        mock_repo.session = MagicMock()
        mock_repo.session.commit = AsyncMock()

        @asynccontextmanager
        async def _repo_ctx(*_a, **_k):
            yield mock_repo

        yaml_out = {"fact_a": "version: '1.1'", "fact_b": "...", "fact_c": "..."}
        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _repo_ctx,
        ):
            self._run(
                tool._save_dax_to_conversion_history(
                    raw_dax=[],
                    yaml_output=yaml_out,
                    sql_output=yaml_out,
                    workspace_id="ws",
                    dataset_id="ds",
                    catalog="main",
                    schema="default",
                )
            )

        data = captured["data"]
        assert data["measure_count"] == 3  # views, not 0
        assert "3 UC metric view(s)" in data["output_summary"]

    def test_fail_open_on_repo_error(self):
        tool = UCMetricViewGeneratorTool()

        @asynccontextmanager
        async def _boom_ctx():
            raise RuntimeError("db down")
            yield  # pragma: no cover

        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _boom_ctx,
        ):
            result = self._run(
                tool._save_dax_to_conversion_history(
                    raw_dax=[],
                    yaml_output={},
                    sql_output={},
                    workspace_id=None,
                    dataset_id=None,
                    catalog="main",
                    schema="default",
                )
            )
        assert result is None


# ---------------------------------------------------------------------------
# Measure DAX fallback (TMDL → SP) for API-mode extraction under a Service Account
# ---------------------------------------------------------------------------


class TestTmdlTablesToMeasures:
    def test_maps_shape_with_dax(self):
        tables = {
            "Fact_Sales": {
                "columns": [],
                "mquery_expression": "",
                "measures": [
                    {"name": "Total Revenue", "expression": "SUM(x)"},
                    {"name": "Margin", "expression": "DIVIDE(a,b)"},
                ],
            }
        }
        out = UCMetricViewGeneratorTool._tmdl_tables_to_measures(tables)
        assert len(out) == 2
        assert out[0]["measure_name"] == "Total Revenue"
        assert out[0]["dax_expression"] == "SUM(x)"
        assert out[0]["proposed_allocation"] == "Fact_Sales"

    def test_skips_nameless_and_empty(self):
        assert UCMetricViewGeneratorTool._tmdl_tables_to_measures({}) == []
        tables = {"T": {"measures": [{"name": "", "expression": "X"}]}}
        assert UCMetricViewGeneratorTool._tmdl_tables_to_measures(tables) == []


class TestExtractMeasuresFallback:
    """_extract_measures_fallback recovers DAX via TMDL (SA first, then SP)."""

    def _fake_gen(self, tmdl_parts_ok=True):
        gen = MagicMock()
        gen.get_fabric_token.return_value = "fab-token"
        gen.fetch_tmdl_parts.return_value = (
            [{"path": "definition/tables/T.tmdl", "payload": "x"}]
            if tmdl_parts_ok
            else None
        )
        gen.parse_tmdl_to_admin_tables.return_value = {
            "Fact": {
                "columns": [],
                "mquery_expression": "",
                "measures": [{"name": "Rev", "expression": "SUM(a)"}],
            }
        }
        return gen

    def test_sa_tmdl_recovers_measures(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen()
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_measures_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret=None,
                username="sa@example.com",
                password="pw",
            )
        assert len(out) == 1
        assert out[0]["measure_name"] == "Rev"
        assert out[0]["dax_expression"] == "SUM(a)"
        # SA branch used username/password
        _, kw = gen.get_fabric_token.call_args
        assert kw["username"] == "sa@example.com"

    def test_falls_through_to_sp_when_no_sa(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen()
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_measures_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret="sp-secret",
                username=None,
                password=None,
            )
        assert len(out) == 1
        # SP branch passes the secret positionally (3rd arg)
        args, _ = gen.get_fabric_token.call_args
        assert "sp-secret" in args

    def test_returns_empty_when_tmdl_unavailable_and_no_creds(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen(tmdl_parts_ok=False)
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_measures_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret=None,
                username=None,
                password=None,
            )
        assert out == []


# ---------------------------------------------------------------------------
# MQuery TMDL fallback (Admin Scanner blocked for Service Accounts)
# ---------------------------------------------------------------------------


class TestTmdlTablesToMquery:
    def test_maps_source_and_skips_empty(self):
        tables = {
            "Fact_Sales": {
                "columns": [],
                "mquery_expression": "let S = X in S",
                "measures": [],
            },
            "Empty": {"columns": [], "mquery_expression": "", "measures": []},
        }
        out = UCMetricViewGeneratorTool._tmdl_tables_to_mquery(tables)
        assert len(out) == 1
        assert out[0]["table_name"] == "Fact_Sales"
        assert out[0]["transpiled_sql"] == "let S = X in S"
        # MUST be "Yes": MQueryParser.parse_json drops entries whose
        # validation_passed does not start with "Yes" (unless SUM+GROUP BY),
        # so "No" here silently discarded every TMDL-recovered table → 0 views.
        assert out[0]["validation_passed"] == "Yes"


class TestExtractMqueryFallback:
    def _fake_gen(self, tmdl_ok=True):
        gen = MagicMock()
        gen.get_fabric_token.return_value = "fab"
        gen.fetch_tmdl_parts.return_value = (
            [{"path": "definition/tables/T.tmdl", "payload": "x"}] if tmdl_ok else None
        )
        gen.parse_tmdl_to_admin_tables.return_value = {
            "Fact": {"columns": [], "mquery_expression": "let S=X in S", "measures": []}
        }
        return gen

    def test_sa_recovers_mquery(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen()
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_mquery_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret=None,
                username="sa@example.com",
                password="pw",
            )
        assert len(out) == 1 and out[0]["table_name"] == "Fact"
        _, kw = gen.get_fabric_token.call_args
        assert kw["username"] == "sa@example.com"

    def test_sp_fallback_when_no_sa(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen()
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_mquery_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret="sp-secret",
                username=None,
                password=None,
            )
        assert len(out) == 1
        args, _ = gen.get_fabric_token.call_args
        assert "sp-secret" in args

    def test_empty_when_no_creds_and_no_tmdl(self):
        tool = UCMetricViewGeneratorTool()
        gen = self._fake_gen(tmdl_ok=False)
        with patch.object(
            UCMetricViewGeneratorTool, "_import_generate_config", return_value=gen
        ):
            out = tool._extract_mquery_fallback(
                workspace_id="ws",
                dataset_id="ds",
                tenant_id="t",
                client_id="c",
                client_secret=None,
                username=None,
                password=None,
            )
        assert out == []


class TestBuildFallbackExtract:
    """Worst-case fallback: per-table M-Query + measures/DAX table.

    When no views generate (all-raw-M model), the run still yields the extracted
    source material grouped per table so the customer has something usable.
    """

    def test_groups_mquery_and_measures_per_table(self):
        measures = [
            {
                "measure_name": "Total",
                "dax_expression": "SUM(DCC[Amt])",
                "proposed_allocation": "DCC_Sales",
            },
            {
                "measure_name": "Cnt",
                "expression": "COUNTROWS(DCC)",
                "table_name": "DCC_Sales",
            },
        ]
        mquery = [{"table_name": "DCC_Sales", "transpiled_sql": "let S in S"}]
        rows = UCMetricViewGeneratorTool._build_fallback_extract(measures, mquery)
        dcc = next(r for r in rows if r["table_name"] == "DCC_Sales")
        assert dcc["measure_count"] == 2
        assert dcc["has_mquery"] is True
        # alt keys (expression) are read
        assert any(m["dax_expression"] == "COUNTROWS(DCC)" for m in dcc["measures"])

    def test_table_with_mquery_but_no_measures_included(self):
        rows = UCMetricViewGeneratorTool._build_fallback_extract(
            [], [{"table_name": "dim_Country", "transpiled_sql": "let S in S"}]
        )
        dim = next(r for r in rows if r["table_name"] == "dim_Country")
        assert dim["measure_count"] == 0 and dim["has_mquery"] is True

    def test_measure_without_allocation_goes_unassigned(self):
        rows = UCMetricViewGeneratorTool._build_fallback_extract(
            [{"measure_name": "X", "dax_expression": "BLANK()"}], []
        )
        assert rows[0]["table_name"] == "__unassigned__"
        assert rows[0]["measure_count"] == 1

    def test_empty_inputs(self):
        assert UCMetricViewGeneratorTool._build_fallback_extract([], []) == []
        assert UCMetricViewGeneratorTool._build_fallback_extract(None, None) == []

    def test_sorted_measures_first(self):
        rows = UCMetricViewGeneratorTool._build_fallback_extract(
            [
                {
                    "measure_name": "M",
                    "dax_expression": "d",
                    "proposed_allocation": "HasMeasures",
                }
            ],
            [
                {"table_name": "NoMeasures", "transpiled_sql": "let S in S"},
                {"table_name": "HasMeasures", "transpiled_sql": "let S in S"},
            ],
        )
        # table with measures sorts before the one without
        assert rows[0]["table_name"] == "HasMeasures"


class TestAgentJunkKwargsGuard:
    """A capable agent (e.g. opus), told to 'call the tool with ALL inputs', may
    pass placeholder strings for the JSON fields — overriding the good flow-injected
    values and causing 'Invalid JSON input: char 0'. The tool must ignore non-JSON
    kwargs when a valid flow-injected default exists.
    """

    def test_junk_kwargs_do_not_override_injected_data(self):
        measures = json.dumps(
            [
                {
                    "measure_name": "total",
                    "original_name": "Total",
                    "dax_expression": "SUM(F[amt])",
                    "proposed_allocation": "F",
                }
            ]
        )
        # Flow injected good data into _default_config:
        tool = UCMetricViewGeneratorTool(
            measures_json=measures, mquery_json="[]", config_json="{}"
        )
        # Agent passes junk placeholders at call time:
        result = tool._run(
            config_json="<config_json>", measures_json="the measures json"
        )
        data = json.loads(result)
        assert not data.get("error", "").startswith(
            "Invalid JSON"
        ), "junk agent kwargs must not defeat the injected JSON data"

    def test_empty_string_json_does_not_error(self):
        tool = UCMetricViewGeneratorTool()
        # Empty strings for the JSON inputs → treated as empty, not a parse error.
        result = tool._run(measures_json="", mquery_json="", config_json="")
        data = json.loads(result)
        assert not data.get("error", "").startswith("Invalid JSON")


# ===========================================================================
# Configured options against arguments (through run(), as the executor calls it)
# ===========================================================================
_RECONCILABLE = {
    "warehouse_id": "wh",
    "workspace_id": "ws",
    "dataset_id": "ds",
    "access_token": "token",
    "enable_reconciliation": True,
}


def _loop_limits(configured: dict, **arguments: object) -> tuple[int, float]:
    """The cycle limit and stop target the reconciliation loop was started with.

    The tool is called through ``run()``, which validates the arguments against
    the schema and passes the result on with the schema's defaults filled in;
    ``_run()`` alone skips that step, which is where a configured option was lost.
    """
    tool = UCMetricViewGeneratorTool(**_RECONCILABLE, **configured)
    with patch(
        "src.services.tools.ucmv_iterative_recon.run_iterative_ucmv_generation",
        return_value={"loop": "ran"},
    ) as loop:
        answer = json.loads(tool.run(measures_json="[]", **arguments))
    assert answer == {"loop": "ran"}
    return loop.call_args.kwargs["max_cycles"], loop.call_args.kwargs["target_pct"]


class TestConfiguredReconciliationLimits:
    def test_with_nothing_configured_or_passed_the_defaults_hold(self):
        assert _loop_limits({}) == (5, 100.0)

    def test_configured_limits_hold_when_the_agent_omits_them(self):
        limits = _loop_limits(
            {"max_reconciliation_cycles": 2, "reconciliation_target_pct": 95.0}
        )

        assert limits == (2, 95.0)

    def test_an_argument_beats_the_configured_limit(self):
        limits = _loop_limits(
            {"max_reconciliation_cycles": 2, "reconciliation_target_pct": 95.0},
            max_reconciliation_cycles=3,
            reconciliation_target_pct=90.0,
        )

        assert limits == (3, 90.0)


_SALES_MEASURES = json.dumps(
    [
        {
            "measure_name": "total_sales",
            "original_name": "Total Sales",
            "dax_expression": "SUM(fact_sales[amount])",
            "proposed_allocation": "fact_sales",
        }
    ]
)
_SALES_MQUERY = json.dumps(
    [
        {
            "table_name": "fact_sales",
            "transpiled_sql": "SELECT region, SUM(amount) AS amount "
            "FROM cat.sch.sales GROUP BY region",
            "validation_passed": "Yes",
        }
    ]
)
_OVERRIDE = {
    "name": "sales_per_row",
    "expr": "SUM(source.amount) / NULLIF(COUNT(*), 0)",
    "comment": "Hand-verified",
}


def _generate(configured: dict, **arguments: object) -> dict:
    tool = UCMetricViewGeneratorTool(mquery_json=_SALES_MQUERY, **configured)
    return json.loads(tool.run(measures_json=_SALES_MEASURES, **arguments))


class TestManualOverridesOption:
    """Hand-written SQL per fact table, ``{table key: [{name, expr, ...}]}``."""

    @pytest.mark.parametrize("as_text", [False, True], ids=["mapping", "json text"])
    def test_a_configured_override_lands_in_the_view(self, as_text):
        overrides = {"fact_sales": [_OVERRIDE]}
        configured = json.dumps(overrides) if as_text else overrides

        out = _generate({"manual_overrides": configured})

        assert "error" not in out
        assert _OVERRIDE["expr"] in out["yaml"]["fact_sales"]
        assert "total_sales" in out["yaml"]["fact_sales"]

    def test_without_it_the_view_has_no_override(self):
        assert "sales_per_row" not in _generate({})["yaml"]["fact_sales"]

    def test_an_argument_is_added_to_the_configured_overrides(self):
        passed = {"name": "max_amount", "expr": "MAX(source.amount)"}

        out = _generate(
            {"manual_overrides": {"fact_sales": [_OVERRIDE]}},
            manual_overrides=json.dumps({"fact_sales": [passed]}),
        )

        assert _OVERRIDE["expr"] in out["yaml"]["fact_sales"]
        assert passed["expr"] in out["yaml"]["fact_sales"]

    def test_for_the_same_measure_the_argument_wins(self):
        passed = {"name": "sales_per_row", "expr": "AVG(source.amount)"}

        out = _generate(
            {"manual_overrides": {"fact_sales": [_OVERRIDE]}},
            manual_overrides=json.dumps({"fact_sales": [passed]}),
        )

        assert "AVG(source.amount)" in out["yaml"]["fact_sales"]
        assert _OVERRIDE["expr"] not in out["yaml"]["fact_sales"]

    @pytest.mark.parametrize(
        ("bad", "said"),
        [
            ("not json", "not valid JSON"),
            (["fact_sales"], "table key"),
            ({"fact_sales": _OVERRIDE}, "a list"),
            ({"fact_sales": ["sales_per_row"]}, "entry 1"),
            ({"fact_sales": [{"expr": "SUM(source.amount)"}]}, "name"),
            ({"fact_sales": [{"name": "sales_per_row", "expr": " "}]}, "expr"),
            ({"fact_sales": [{**_OVERRIDE, "window": "trailing"}]}, "window"),
        ],
    )
    def test_a_malformed_value_is_refused_and_nothing_is_generated(self, bad, said):
        out = _generate({"manual_overrides": bad})

        assert set(out) == {"error"}
        assert "manual_overrides" in out["error"]
        assert said in out["error"]


_WHAT_IF_MEASURES = json.dumps(
    [
        {
            "measure_name": "total_sales",
            "original_name": "Total Sales",
            "dax_expression": "SUM(fact_sales[amount])",
            "proposed_allocation": "fact_sales",
        },
        {
            "measure_name": "uplifted",
            "original_name": "Uplifted",
            "dax_expression": "SUM(fact_sales[amount]) * SELECTEDVALUE('Uplift'[Uplift])",
            "proposed_allocation": "fact_sales",
        },
    ]
)


def _what_if(configured: dict, **arguments: object) -> list:
    tool = UCMetricViewGeneratorTool(mquery_json=_SALES_MQUERY, **configured)
    out = json.loads(tool.run(measures_json=_WHAT_IF_MEASURES, **arguments))
    found = out["limitations"]["what_if_parameters"]["parameters"]
    return [(p["parameter"], p["value"], p["source"]) for p in found]


class TestWhatIfValuesOption:
    """``what_if_values`` as a mapping (a nested mapping of ``kasal.yml``) or as its JSON text."""

    SUPPLIED = [("Uplift[Uplift]", 25.0, "supplied")]

    @pytest.mark.parametrize("value", [{"Uplift": 25}, '{"Uplift": 25}'], ids=["mapping", "json text"])
    def test_a_configured_value_reaches_the_translation(self, value):
        assert _what_if({"what_if_values": value}) == self.SUPPLIED

    @pytest.mark.parametrize("value", [{"Uplift": 25}, '{"Uplift": 25}'], ids=["mapping", "json text"])
    def test_a_value_passed_as_an_argument_reaches_the_translation(self, value):
        assert _what_if({}, what_if_values=value) == self.SUPPLIED

    def test_without_it_the_parameter_has_no_value(self):
        assert _what_if({}) == [("Uplift[Uplift]", None, None)]

    @pytest.mark.parametrize(
        ("bad", "said"),
        [
            ("25", "must be a JSON object"),
            ("Uplift=25", "is not JSON"),
            ([25], "must be a JSON object"),
            ({"Uplift": "25"}, "must be a number"),
            ({"Uplift": {"value": 25}}, "must be a number"),
        ],
    )
    def test_a_value_that_cannot_be_read_is_refused_not_dropped(self, bad, said):
        with pytest.raises(ValueError, match=said):
            _what_if({"what_if_values": bad})
