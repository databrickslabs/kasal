"""PipelineConfigGeneratorTool source enrichment: source tables from M queries, filter sets from the warehouse, fact join maps."""

from unittest.mock import AsyncMock, patch

import pytest

from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorTool,
)
from src.services.tools.pipeline_config_generator_utils.warehouse_enrichment import (
    enrich_fact_join_map_llm,
    enrich_filter_sets_from_warehouse,
)


class TestEnrichSourceTablesFromMquery:
    """P1: _enrich_source_tables_from_mquery fills join_key_map[dim].source_table
    from the dimension's connector M-query. Additive-only; returns an audit log."""

    def _tool(self):

        return PipelineConfigGeneratorTool()

    def test_fills_source_table_from_connector_m(self):
        tool = self._tool()
        config = {
            "join_key_map": {
                "Dim_wkctr": {
                    "alias": "dim_wkctr",
                    "join_key": "plant_workcenter_key",
                    "dim_columns": ["bic_cwc_type"],
                }
            }
        }
        admin = {
            "Dim_wkctr": {
                "mquery_expression": (
                    'let Source = Databricks.Catalogs("h","p")'
                    '{[Name="cat1"]}[Data]{[Name="sch1"]}[Data]{[Name="ca_dim_workcenter"]}[Data] in Source'
                )
            }
        }
        log = tool._enrich_source_tables_from_mquery(config, admin)
        assert (
            config["join_key_map"]["Dim_wkctr"]["source_table"]
            == "cat1.sch1.ca_dim_workcenter"
        )
        assert any(e["status"] == "filled" and e["target"] == "Dim_wkctr" for e in log)

    def test_does_not_overwrite_existing_value(self):
        tool = self._tool()
        config = {
            "join_key_map": {
                "Dim_x": {
                    "alias": "dim_x",
                    "join_key": "k",
                    "source_table": "already.set.here",
                }
            }
        }
        admin = {
            "Dim_x": {
                "mquery_expression": (
                    'Databricks.Catalogs(){[Name="a"]}[Data]{[Name="b"]}[Data]{[Name="c"]}[Data]'
                )
            }
        }
        tool._enrich_source_tables_from_mquery(config, admin)
        assert config["join_key_map"]["Dim_x"]["source_table"] == "already.set.here"

    def test_overwrites_todo_placeholder(self):
        tool = self._tool()
        config = {
            "join_key_map": {
                "Dim_x": {
                    "alias": "dim_x",
                    "join_key": "k",
                    "source_table": "TODO: physical UC table",
                }
            }
        }
        admin = {
            "Dim_x": {
                "mquery_expression": (
                    'Databricks.Catalogs(){[Name="a"]}[Data]{[Name="b"]}[Data]{[Name="c"]}[Data]'
                )
            }
        }
        tool._enrich_source_tables_from_mquery(config, admin)
        assert config["join_key_map"]["Dim_x"]["source_table"] == "a.b.c"

    def test_unresolvable_m_logs_skip_with_reason(self):
        tool = self._tool()
        config = {"join_key_map": {"Selector": {"alias": "sel", "join_key": "k"}}}
        admin = {
            "Selector": {
                "mquery_expression": (
                    "let Source = Table.FromRows(Json.Document(Binary.Decompress("
                    'Binary.FromText("x",BinaryEncoding.Base64)))) in Source'
                )
            }
        }
        log = tool._enrich_source_tables_from_mquery(config, admin)
        assert "source_table" not in config["join_key_map"]["Selector"]
        skip = [e for e in log if e["target"] == "Selector"][0]
        assert skip["status"] == "skipped"
        assert "inline constant" in skip["detail"]

    def test_missing_admin_entry_logs_skip(self):
        tool = self._tool()
        config = {"join_key_map": {"Dim_orphan": {"alias": "o", "join_key": "k"}}}
        log = tool._enrich_source_tables_from_mquery(config, {})
        assert config["join_key_map"]["Dim_orphan"].get("source_table") is None
        assert any(e["status"] == "skipped" for e in log)

    def test_empty_join_key_map_returns_empty_log(self):
        tool = self._tool()
        assert tool._enrich_source_tables_from_mquery({}, {}) == []


class TestEnrichFilterSetsFromWarehouse:
    """P2: enrich_filter_sets_from_warehouse resolves flag-column filter_sets via
    a warehouse SELECT DISTINCT. Gated on warehouse_id; additive-only."""

    def _config(self):
        # a dim whose source_table is resolved (by P1) and whose columns include
        # both the flag and a business value column
        return {
            "join_key_map": {
                "Dim_wkctr": {
                    "alias": "dim_wkctr",
                    "join_key": "k",
                    "source_table": "cat.sch.dim_workcenter",
                    "dim_columns": ["cwc_filter", "bic_cwc_type"],
                }
            }
        }

    @pytest.mark.asyncio
    async def test_fills_filter_set_from_warehouse(self):

        config = self._config()
        measures = [{"expression": "CALCULATE(SUM(f[v]), dim[cwc_filter]=1)"}]
        admin = {"Dim_wkctr": {}}
        with (
            patch(
                "src.services.powerbi.pipeline_config._detect_cwc_filter_column",
                return_value="cwc_filter",
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.select_distinct",
                new=AsyncMock(
                    return_value={"success": True, "values": ["APET", "CAN", "PET"]}
                ),
            ),
        ):
            log = await enrich_filter_sets_from_warehouse(
                config, admin, measures, "wh", None
            )
        assert config["filter_sets"]["CWC_FILTER"] == ["APET", "CAN", "PET"]
        assert any(e["status"] == "filled" and e["key"] == "filter_sets" for e in log)

    @pytest.mark.asyncio
    async def test_no_flag_column_skips(self):

        config = self._config()
        with (
            patch(
                "src.services.powerbi.pipeline_config._detect_cwc_filter_column",
                return_value="TODO: CWC filter column if applicable",
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.select_distinct",
                new=AsyncMock(),
            ) as mock_sd,
        ):
            log = await enrich_filter_sets_from_warehouse(config, {}, [], "wh", None)
        mock_sd.assert_not_awaited()  # no warehouse query when no flag detected
        assert log[0]["status"] == "skipped"

    @pytest.mark.asyncio
    async def test_no_resolved_source_table_skips(self):

        # source_table still a TODO → P2 cannot query
        config = {
            "join_key_map": {
                "Dim_x": {
                    "alias": "d",
                    "join_key": "k",
                    "source_table": "TODO: fill",
                    "dim_columns": ["cwc_filter", "bic_cwc_type"],
                }
            }
        }
        with (
            patch(
                "src.services.powerbi.pipeline_config._detect_cwc_filter_column",
                return_value="cwc_filter",
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.select_distinct",
                new=AsyncMock(),
            ) as mock_sd,
        ):
            log = await enrich_filter_sets_from_warehouse(config, {}, [], "wh", None)
        mock_sd.assert_not_awaited()
        assert log[0]["status"] == "skipped"

    @pytest.mark.asyncio
    async def test_existing_filter_set_not_overwritten(self):

        config = self._config()
        config["filter_sets"] = {"CWC_FILTER": ["EXISTING"]}
        with (
            patch(
                "src.services.powerbi.pipeline_config._detect_cwc_filter_column",
                return_value="cwc_filter",
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.select_distinct",
                new=AsyncMock(return_value={"success": True, "values": ["NEW"]}),
            ),
        ):
            log = await enrich_filter_sets_from_warehouse(config, {}, [], "wh", None)
        assert config["filter_sets"]["CWC_FILTER"] == ["EXISTING"]  # untouched
        assert any(e["status"] == "skipped" for e in log)

    @pytest.mark.asyncio
    async def test_query_error_becomes_log_note(self):

        config = self._config()
        with (
            patch(
                "src.services.powerbi.pipeline_config._detect_cwc_filter_column",
                return_value="cwc_filter",
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.select_distinct",
                new=AsyncMock(return_value={"success": False, "error": "perm denied"}),
            ),
        ):
            log = await enrich_filter_sets_from_warehouse(config, {}, [], "wh", None)
        assert "filter_sets" not in config or "CWC_FILTER" not in config.get(
            "filter_sets", {}
        )
        assert any(e["status"] == "error" for e in log)


class TestEnrichFactJoinMapLlm:
    """P3 assembler: ONE LLM call drafts fact_join_map; additive + marked draft."""

    @pytest.mark.asyncio
    async def test_drafts_join_key_and_marks_verify(self):

        config = {
            "fact_join_map": {
                "FactB": {"alias": "fact_b", "join_key": "TODO: grain decision — ..."}
            },
            "join_key_map": {"FactB": {"source_table": "cat.sch.fact_b"}},
        }
        with (
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.run_query",
                new=AsyncMock(
                    return_value={"success": True, "columns": ["n"], "rows": [[100]]}
                ),
            ),
            patch(
                "src.services.llm.manager.LLMManager.completion",
                new=AsyncMock(
                    return_value='{"FactB": {"join_key": "plant_workcenter_key", "union_mode": true}}'
                ),
            ),
        ):
            log = await enrich_fact_join_map_llm(config, ["FactB"], "wh", None)
        jk = config["fact_join_map"]["FactB"]["join_key"]
        assert "plant_workcenter_key" in jk
        assert "TODO: verify" in jk  # drafted joins must be human-confirmed
        assert config["fact_join_map"]["FactB"]["union_mode"] is True
        assert any(e["status"] == "filled" for e in log)

    @pytest.mark.asyncio
    async def test_non_todo_join_key_preserved(self):

        config = {
            "fact_join_map": {"FactB": {"alias": "fact_b", "join_key": "human_key"}},
            "join_key_map": {"FactB": {"source_table": "cat.sch.fact_b"}},
        }
        with (
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.run_query",
                new=AsyncMock(return_value={"success": True, "rows": [[1]]}),
            ),
            patch(
                "src.services.llm.manager.LLMManager.completion",
                new=AsyncMock(
                    return_value='{"FactB": {"join_key": "should_not_apply"}}'
                ),
            ),
        ):
            log = await enrich_fact_join_map_llm(config, ["FactB"], "wh", None)
        assert config["fact_join_map"]["FactB"]["join_key"] == "human_key"  # untouched
        assert any(e["status"] == "skipped" for e in log)

    @pytest.mark.asyncio
    async def test_llm_failure_becomes_error_log(self):

        config = {
            "fact_join_map": {"FactB": {"alias": "f", "join_key": "TODO: x"}},
            "join_key_map": {"FactB": {"source_table": "cat.sch.fact_b"}},
        }
        with (
            patch(
                "src.services.tools.metric_view_utils.uc_query.resolve_workspace_and_warehouse",
                new=AsyncMock(
                    return_value=("https://x.cloud.databricks.com", "wh", {})
                ),
            ),
            patch(
                "src.services.tools.metric_view_utils.uc_query.run_query",
                new=AsyncMock(return_value={"success": True, "rows": [[1]]}),
            ),
            patch(
                "src.services.llm.manager.LLMManager.completion",
                new=AsyncMock(side_effect=RuntimeError("LLM unavailable")),
            ),
        ):
            log = await enrich_fact_join_map_llm(config, ["FactB"], "wh", None)
        assert config["fact_join_map"]["FactB"]["join_key"] == "TODO: x"  # unchanged
        assert any(e["status"] == "error" for e in log)
