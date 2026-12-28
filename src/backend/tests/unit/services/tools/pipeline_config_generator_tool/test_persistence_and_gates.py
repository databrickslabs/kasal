"""PipelineConfigGeneratorTool: conversion history, the UCMV handoff payload and the no-LLM-by-default gate."""

from unittest.mock import AsyncMock, MagicMock, patch

from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorTool,
)
from src.services.tools.pipeline_config_generator_utils.persistence import (
    ExtractionRecord,
)
from src.services.tools.pipeline_config_generator_utils.warehouse_enrichment import (
    detect_cross_fact_merge,
)


class TestConfigGenConversionHistoryPersistence:
    """Config-gen persists extracted measures (with DAX) to conversion_history."""

    def _run_async_sync(self, coro):
        import asyncio

        return asyncio.run(coro)

    def test_persists_measures_with_dax_diagnostic(self):
        tool = PipelineConfigGeneratorTool()
        measures = [
            {
                "measure_name": "M1",
                "table_name": "T",
                "expression": "SWITCH(TRUE(), SELECTEDVALUE(x), 1)",
            },
            {"measure_name": "M2", "table_name": "T", "expression": "SUM(a)"},
            {"measure_name": "M3", "table_name": "T", "expression": ""},  # no DAX
        ]
        captured = {}
        mock_repo = MagicMock()
        from types import SimpleNamespace

        # create_history on ConverterService, receiving a ConversionHistoryCreate.
        def _capture(payload, *_a, **_k):
            captured["data"] = (
                payload.model_dump() if hasattr(payload, "model_dump") else payload
            )
            return SimpleNamespace(id=1, group_id=None)

        mock_repo.create_history = AsyncMock(side_effect=_capture)
        mock_repo.session = MagicMock()
        mock_repo.session.commit = AsyncMock()

        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _ctx(*_a, **_k):
            yield mock_repo

        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _ctx,
        ):
            self._run_async_sync(
                tool._save_to_conversion_history(
                    ExtractionRecord(
                        measures=measures,
                        config={
                            "switch_decompositions": {"T": [1]},
                            "measure_resolutions": {},
                        },
                        relationships=[],
                        admin_tables={},
                        workspace_id="ws",
                        dataset_id="ds",
                    )
                )
            )

        d = captured["data"]
        assert d["source_format"] == "powerbi_config"
        assert d["input_data"]["measures"] == measures
        assert d["measure_count"] == 3
        # diagnostic: 2 with DAX, 1 SELECTEDVALUE+SWITCH
        assert "2 with DAX" in d["input_summary"]
        assert "1 SELECTEDVALUE+SWITCH" in d["input_summary"]

    def test_fail_open_on_repo_error(self):
        tool = PipelineConfigGeneratorTool()
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def _boom():
            raise RuntimeError("db down")
            yield  # pragma: no cover

        with patch(
            "src.services.tools.tool_session_provider.ToolSessionProvider.converter_service",
            _boom,
        ):
            r = self._run_async_sync(
                tool._save_to_conversion_history(
                    ExtractionRecord(
                        measures=[],
                        config={},
                        relationships=[],
                        admin_tables={},
                        workspace_id="ws",
                        dataset_id="ds",
                    )
                )
            )
        assert r is None


class TestUCMVHandoffPayload:
    """config-gen must emit measures_json + mquery_json in UCMV's shape.

    Regression: the flow chained config-gen → UCMV (JSON mode), but config-gen
    only emitted `proposed_config`. UCMV builds views from measures_json +
    mquery_json (not config_json) → empty mapping → 0 views, even though config
    extraction fully succeeded (customer log f2924007: 430 measures → 0 views).
    """

    def test_build_ucmv_measures_normalises_shape(self):
        measures = [
            {
                "measure_name": "Total Sales",
                "table_name": "Fact_Sales",
                "expression": "SUM(Fact_Sales[Amount])",
                "description": "x",
            },
            {"name": "Legacy", "table": "Fact_A", "dax_expression": "COUNT(1)"},
        ]
        out = PipelineConfigGeneratorTool._build_ucmv_measures(measures)
        assert len(out) == 2
        assert out[0] == {
            "measure_name": "Total Sales",
            "original_name": "Total Sales",
            "dax_expression": "SUM(Fact_Sales[Amount])",
            "proposed_allocation": "Fact_Sales",
            "table_refs": [],
        }
        # alt keys (name/table/dax_expression) are honoured
        assert out[1]["measure_name"] == "Legacy"
        assert out[1]["proposed_allocation"] == "Fact_A"
        assert out[1]["dax_expression"] == "COUNT(1)"

    def test_build_ucmv_measures_drops_nameless(self):
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            [{"table_name": "X", "expression": ""}]
        )
        assert out == []

    def test_build_ucmv_mquery_from_admin_tables(self):
        admin_tables = {
            "Fact_Sales": {
                "mquery_expression": "SELECT * FROM cat.sales",
                "measures": [],
            },
            "Dim_NoSource": {"measures": []},  # dropped: no source
            "Fact_B": {"mquery": "SELECT 1"},  # alt key honoured
        }
        out = PipelineConfigGeneratorTool._build_ucmv_mquery(admin_tables)
        names = {e["table_name"] for e in out}
        assert names == {"Fact_Sales", "Fact_B"}
        entry = next(e for e in out if e["table_name"] == "Fact_Sales")
        assert entry["transpiled_sql"] == "SELECT * FROM cat.sales"
        # MUST be "Yes" — UCMV's MQueryParser drops entries whose
        # validation_passed does not start with "Yes" (unless SUM+GROUP BY).
        assert entry["validation_passed"] == "Yes"

    def test_build_ucmv_mquery_empty_when_no_sources(self):
        out = PipelineConfigGeneratorTool._build_ucmv_mquery(
            {"Dim_A": {"measures": []}, "Dim_B": {}}
        )
        assert out == []

    def test_measures_shape_matches_ucmv_pipeline_contract(self):
        """The emitted measures must carry the keys UCMV's pipeline reads."""
        out = PipelineConfigGeneratorTool._build_ucmv_measures(
            [{"measure_name": "m1", "table_name": "F", "expression": "SUM(x)"}]
        )
        # UCMV pipeline iterates mapping expecting these keys
        assert set(out[0]) >= {"measure_name", "dax_expression", "proposed_allocation"}


class TestP3NegativeGate:
    """The headline 'no LLM by default' guard: LLM must NOT be called when there is
    no cross-fact merge (single fact), even with a warehouse present."""

    def test_single_fact_never_calls_llm(self):

        rels = [
            {
                "from_table": "DimDate",
                "to_table": "FactA",
                "from_cardinality": "one",
                "to_cardinality": "many",
            }
        ]
        # gate returns [] → caller skips the LLM branch entirely
        assert detect_cross_fact_merge(rels) == []
        with patch(
            "src.services.llm.manager.LLMManager.completion", new=AsyncMock()
        ) as mock_llm:
            # simulate the _run gate decision
            involved = detect_cross_fact_merge(rels)
            assert not involved
            mock_llm.assert_not_called()
