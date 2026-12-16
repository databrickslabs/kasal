"""UCMVSourceLayerTool: action dispatch, the no-I/O emit path, deploy wiring."""

import json
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest

from src.services.tools import ucmv_source_layer_tool as tool_module
from src.services.tools.ucmv_source_layer_tool import (
    ACTIONS,
    UCMVSourceLayerTool,
    _operation_url,
    _sql_result,
)
from src.services.tools.ucmv_source_layer_utils.pbi_client import PbiError
from src.services.tools.ucmv_source_layer_utils.sql_types import SqlError, SqlResult

ENTRIES = json.dumps(
    [
        {"table": "Dim", "source_table": "raw.sales.dim"},
        {"table": "Fact", "native_sql": "SELECT * FROM raw.sales.fact"},
    ]
)


def _tool(**overrides):
    cfg = {"catalog": "cat", "schema_name": "sch", "view_specs_json": ENTRIES}
    cfg.update(overrides)
    return UCMVSourceLayerTool(**cfg)


def test_default_config_and_actions():
    tool = UCMVSourceLayerTool()
    assert tool.name == "UCMV Source Layer Manager"
    assert tool._default_config["action"] == "emit"
    assert tool._default_config["materialized"] is True
    assert ACTIONS == (
        "emit",
        "deploy",
        "load_snapshots",
        "refresh",
        "count_check",
        "setup_access",
    )


def test_unknown_action_is_reported_not_raised():
    out = json.loads(_tool()._run(action="drop_everything"))
    assert "must be one of" in out["error"]


def test_emit_needs_no_connection_and_returns_views():
    out = json.loads(
        _tool(
            row_filters=json.dumps(
                {"Fact": {"function": "main.gov.fn", "columns": ["c"]}}
            )
        )._run(action="emit")
    )
    assert out["action"] == "emit"
    assert set(out["views"]) == {"Dim", "Fact"}
    assert "ROW FILTER" in out["views"]["Fact"]["ddl"]
    assert out["views"]["Dim"]["row_filter"] is None


def test_missing_catalog_is_a_clear_error():
    out = json.loads(UCMVSourceLayerTool(view_specs_json=ENTRIES)._run(action="emit"))
    assert "catalog and schema_name are required" in out["error"]


def test_bad_row_filter_config_fails_with_message():
    bad = json.dumps({"Fact": {"function": "main.gov.fn", "constants": ["z" * 300]}})
    out = json.loads(_tool(row_filters=bad)._run(action="emit"))
    assert "255" in out["error"] or "characters" in out["error"]


def test_deploy_runs_views_in_order_and_reports_a_failure():
    executed = []

    def fake_sql(statement):
        if statement.startswith("CREATE SCHEMA"):
            return SqlResult()
        executed.append(statement)
        if "src_fact" in statement:
            raise SqlError("no such table")
        return SqlResult()

    tool = _tool()
    tool._sql = lambda _get: fake_sql  # no Databricks auth in tests
    out = json.loads(tool._run(action="deploy"))
    assert out["all_deployed"] is False
    statuses = [s["status"] for s in out["deploy"]]
    assert "failed" in statuses
    assert len(executed) == 2


def test_a_failed_view_skips_only_the_views_that_read_it():
    """One failed view used to stop every later view; now only its dependants wait."""
    entries = json.dumps(
        [
            {"table": "Banner", "source_table": "raw.sales.banner"},
            {
                "table": "Reads Banner",
                "native_sql": "SELECT * FROM cat.sch.`src_banner`",
            },
            {
                "table": "Reads Reads",
                "native_sql": "SELECT * FROM cat.sch.`src_reads_banner`",
            },
            {"table": "Alone", "source_table": "raw.sales.alone"},
            {"table": "Zeta", "native_sql": "SELECT * FROM raw.sales.zeta"},
        ]
    )
    executed = []

    def fake_sql(statement):
        if statement.startswith("CREATE SCHEMA"):
            return SqlResult()
        executed.append(statement)
        if "raw`.`sales`.`banner`" in statement:
            raise SqlError("TABLE_OR_VIEW_NOT_FOUND")
        return SqlResult()

    tool = _tool(view_specs_json=entries)
    tool._sql = lambda _get: fake_sql
    out = json.loads(tool._run(action="deploy"))
    by_view = {s["view"].rsplit(".", 1)[-1].strip("`"): s for s in out["deploy"]}
    assert by_view["src_banner"]["status"] == "failed"
    assert by_view["src_alone"]["status"] == "deployed"
    assert by_view["src_zeta"]["status"] == "deployed"
    assert by_view["src_reads_banner"]["status"] == "not attempted"
    assert "src_banner" in by_view["src_reads_banner"]["reason"]
    # Transitive: a view reading a skipped view is skipped too, never sent.
    assert by_view["src_reads_reads"]["status"] == "not attempted"
    assert "src_reads_banner" in by_view["src_reads_reads"]["reason"]
    assert len(executed) == 3
    assert out["all_deployed"] is False


def test_refresh_requires_catalog_before_any_connection():
    out = json.loads(UCMVSourceLayerTool(views="src_a")._run(action="refresh"))
    assert "catalog and schema_name are required" in out["error"]


def test_count_check_requires_pbi_table():
    out = json.loads(_tool(uc_object="sch.src_sales")._run(action="count_check"))
    assert out["error"] == "pbi_table is required for count_check"


def test_sql_result_parses_statement_payload_without_failing_on_empty():
    payload = {
        "manifest": {"schema": {"columns": [{"name": "table_name"}, {"name": "n"}]}},
        "result": {"data_array": [["a", "1"], [None, None]]},
    }
    result = _sql_result(payload)
    assert result.columns == ["table_name", "n"]
    assert result.rows == [["a", "1"], [None, None]]
    assert _sql_result({}).rows == []


def test_setup_access_is_dry_run_by_default_and_runs_only_when_confirmed():
    tool = _tool()
    cfg = {
        "access_schema": "cat.common",
        "reader_groups": "grp_a, grp_b",
        "access_rows": json.dumps(
            [
                {
                    "group_name": "grp_a",
                    "field": "company_code",
                    "value": "C1",
                    "reason": "r",
                }
            ]
        ),
    }
    dry = json.loads(tool._run(action="setup_access", **cfg))
    assert dry["mode"] == "dry_run"
    assert any("CREATE OR REPLACE FUNCTION" in s for s in dry["statements"])
    assert any(
        "GRANT EXECUTE ON FUNCTION" in s and "`grp_b`" in s for s in dry["statements"]
    )
    assert any(s.startswith("MERGE INTO") for s in dry["statements"])

    executed = []
    tool._sql = lambda _get: lambda statement: executed.append(statement) or SqlResult()
    done = json.loads(tool._run(action="setup_access", confirm=True, **cfg))
    assert done["mode"] == "executed"
    assert done["all_applied"] is True
    assert executed == dry["statements"]


def test_setup_access_requires_a_catalog_schema_access_schema():
    out = json.loads(_tool()._run(action="setup_access", access_schema="just_schema"))
    assert "access_schema must be catalog.schema" in out["error"]


def test_emit_reports_fact_rls_warning_and_accepts_shorthand():
    entries = json.dumps(
        [
            {"table": "Dim", "source_table": "raw.sales.dim"},
            {"table": "Fact", "source_table": "raw.sales.fact"},
        ]
    )
    relationships = json.dumps(
        [
            {
                "from_table": "Fact",
                "from_column": "k",
                "to_table": "Dim",
                "to_column": "k",
            }
        ]
    )
    out = json.loads(
        _tool(
            view_specs_json=entries,
            access_schema="cat.common",
            row_filters=json.dumps(
                {"Dim": {"value_access": {"field": "company_code", "column": "cc"}}}
            ),
            relationships_json=relationships,
        )._run(action="emit")
    )
    assert out["rls_warnings"] == [
        "Fact is not filtered by company_code: a filter on Dim does not reach it; "
        "add the column to the fact MV and a value_access filter"
    ]
    assert out["views"]["Dim"]["row_filter"]["function"] == "cat.common.value_access"


OP_GUID = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"


def test_the_model_definition_operation_is_polled_on_fabric_only():
    fabric = f"https://api.fabric.microsoft.com/v1/operations/{OP_GUID}"
    assert _operation_url(httpx.Headers({"Location": fabric})) == fabric
    cluster = httpx.Headers(
        {
            "Location": f"https://wabi-north-europe-redirect.analysis.windows.net/v1/operations/{OP_GUID}"
        }
    )
    assert _operation_url(cluster) == fabric
    with pytest.raises(PbiError):
        _operation_url(httpx.Headers({"Location": "https://evil.example.com/op"}))


# ---------------------------------------------------------------------------
# Configured options against arguments (through run(), as the executor calls it)
# ---------------------------------------------------------------------------
ACCESS = {"access_schema": "cat.common", "reader_groups": "grp_a"}


def _as_an_agent(configured: dict, **arguments: object) -> dict:
    """Call the tool through ``run()``: it validates the arguments against the
    schema and passes the result on with the schema's defaults filled in.
    ``_run()`` alone skips that step, which is where a configured option was lost.
    """
    tool = _tool(**configured)
    tool._sql = lambda _get: lambda statement: SqlResult()  # no Databricks auth
    tool._pbi = lambda _get: SimpleNamespace(dax=None, last_completed_refresh=None)
    return json.loads(tool.run(**arguments))


def _materialized(configured: dict, **arguments: object) -> bool:
    out = _as_an_agent(configured, action="emit", **arguments)
    return "CREATE OR REPLACE MATERIALIZED VIEW" in out["views"]["Dim"]["ddl"]


def _skips_if_unchanged(configured: dict, **arguments: object) -> bool:
    with patch.object(tool_module, "run_refresh", return_value={}) as refresh:
        _as_an_agent(configured, action="refresh", **arguments)
    return refresh.call_args.args[0].skip_if_unchanged


def _compares_sums(configured: dict, **arguments: object) -> bool:
    pair = {"pbi_table": "Sales", "uc_object": "sch.src_sales", **configured}
    with patch.object(tool_module, "run_count_check", return_value={}) as check:
        _as_an_agent(pair, action="count_check", **arguments)
    return check.call_args.args[0].sums


def _setup_mode(configured: dict, **arguments: object) -> str:
    out = _as_an_agent({**ACCESS, **configured}, action="setup_access", **arguments)
    return out["mode"]


def test_with_nothing_configured_or_passed_the_defaults_hold():
    assert _materialized({}) is True
    assert _skips_if_unchanged({}) is False
    assert _compares_sums({}) is False
    assert _setup_mode({}) == "dry_run"


@pytest.mark.parametrize(
    ("reads", "option", "default"),
    [
        (_materialized, "materialized", True),
        (_skips_if_unchanged, "skip_if_unchanged", False),
        (_compares_sums, "sums", False),
    ],
)
def test_an_option_is_the_argument_then_the_configuration_then_the_default(
    reads, option, default
):
    other = not default

    assert reads({option: other}) is other
    assert reads({option: other}, **{option: default}) is default
    assert reads({option: default}, **{option: other}) is other
    assert reads({}, **{option: other}) is other


def test_a_configured_confirm_runs_setup_access_when_the_agent_omits_it():
    assert _setup_mode({"confirm": True}) == "executed"


def test_a_configured_confirm_false_cannot_be_turned_into_a_write_by_an_argument():
    """Configuration is a lock: setup_access creates the access functions, grants
    the reader groups and merges rows into row_access_map, so ``confirm: false``
    set by a person is not the agent's to lift."""
    out = _as_an_agent(
        {**ACCESS, "confirm": False}, action="setup_access", confirm=True
    )

    assert out["mode"] == "dry_run"
    assert "configuration" in out["locked"]


def test_an_argument_can_hold_back_a_setup_the_configuration_confirms():
    assert _setup_mode({"confirm": True}, confirm=False) == "dry_run"


def test_with_nothing_configured_the_argument_confirms_setup_access():
    assert _setup_mode({}, confirm=True) == "executed"


def _refresh_tool(**cfg):
    statements = []

    def fake_sql(statement):
        statements.append(statement)
        if "information_schema" in statement:
            return SqlResult(
                columns=["table_name", "last_altered"],
                rows=[["src_a", "2026-12-01 00:00:00"]],
            )
        return SqlResult()

    tool = UCMVSourceLayerTool(catalog="cat", schema_name="sch", **cfg)
    tool._sql = lambda _get: fake_sql

    def no_pbi(_get):
        raise ValueError("No credentials available")

    tool._pbi = no_pbi
    return tool, statements


def test_refresh_without_snapshots_or_skip_needs_no_power_bi():
    """refresh asked Power BI for its last refresh even when nothing read it, so a
    plain view refresh failed with "No credentials available"."""
    tool, statements = _refresh_tool()
    out = json.loads(tool._run(action="refresh"))
    assert "error" not in out
    assert out["views"] == [{"view": "src_a", "status": "refreshed"}]
    assert out["pbi_last_refresh_utc"] is None
    assert any(s.startswith("REFRESH MATERIALIZED VIEW") for s in statements)


def test_refresh_with_skip_if_unchanged_still_needs_power_bi():
    tool, _ = _refresh_tool(skip_if_unchanged=True)
    out = json.loads(tool._run(action="refresh"))
    assert "No credentials available" in out["error"]


def test_refresh_with_snapshots_still_needs_power_bi():
    specs = json.dumps([{"pbi_table": "Targets"}])
    tool, _ = _refresh_tool(snapshot_tables_json=specs)
    out = json.loads(tool._run(action="refresh"))
    assert "No credentials available" in out["error"]


def test_deploy_creates_the_target_schema_first():
    """A deploy into a new schema failed on every view (SCHEMA_NOT_FOUND)."""
    executed = []

    def fake_sql(statement):
        executed.append(statement)
        return SqlResult()

    tool = _tool()
    tool._sql = lambda _get: fake_sql
    out = json.loads(tool._run(action="deploy"))
    assert executed[0] == "CREATE SCHEMA IF NOT EXISTS `cat`.`sch`"
    assert sum(s.startswith("CREATE SCHEMA") for s in executed) == 1
    assert out["all_deployed"] is True
    assert "schema_errors" not in out


def test_a_schema_that_cannot_be_created_is_reported_and_views_still_tried():
    def fake_sql(statement):
        if statement.startswith("CREATE SCHEMA"):
            raise SqlError("PERMISSION_DENIED")
        return SqlResult()

    tool = _tool()
    tool._sql = lambda _get: fake_sql
    out = json.loads(tool._run(action="deploy"))
    assert "PERMISSION_DENIED" in out["schema_errors"][0]
    assert out["all_deployed"] is True
