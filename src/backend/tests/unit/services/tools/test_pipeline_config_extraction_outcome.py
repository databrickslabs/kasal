"""A Power BI call that keeps failing is retried, and is never silently an empty input.

The real case (2026-12-07): the relationships query timed out once, the run
completed with ``relationships_extracted: 0`` and a line in ``warnings``, and the
next step built on a model without relationships. No test here waits: the retry's
sleep is patched.
"""

import json
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.services.powerbi import http_retry
from src.services.powerbi.fabric_definition import ModelDefinition
from src.services.tools.pipeline_config_generator_tool import (
    PipelineConfigGeneratorTool,
)
from src.services.tools.pipeline_config_generator_utils.extraction_outcome import (
    MEASURES,
    MODEL_DEFINITION,
    RELATIONSHIPS,
    TABLE_SOURCES,
    degraded_inputs,
    extraction_error,
)
from src.services.tools.uc_metric_view_generator_utils import pbi_api_extraction
from src.services.tools.uc_metric_view_generator_utils.pbi_api_extraction import (
    RELATIONSHIPS_ERROR_KEY,
    PbiExtractionError,
    api_relationships,
)

# The text of the failure as the run reported it.
READ_TIMEOUT = (
    "HTTPSConnectionPool(host='api.powerbi.com', port=443): Read timed out. "
    "(read timeout=60)"
)
WARNING = f"API 1 (Relationships) failed (SA + SP): {READ_TIMEOUT}"

WORKSPACE = "11111111-1111-1111-1111-111111111111"
DATASET = "22222222-2222-2222-2222-222222222222"
_KWARGS = {
    "workspace_id": WORKSPACE,
    "dataset_id": DATASET,
    "tenant_id": "33333333-3333-3333-3333-333333333333",
    "client_id": "44444444-4444-4444-4444-444444444444",
    "client_secret": "not-a-real-secret",
    "username": "svc@example.com",
    "password": "not-a-real-password",
    "admin_client_id": "55555555-5555-5555-5555-555555555555",
    "admin_client_secret": "not-a-real-admin-secret",
    "catalog": "my_catalog",
    "schema_name": "metrics",
}
_RELATIONSHIP_ROW = {
    "[FromTable]": "Fact_Sales",
    "[FromColumn]": "customer_key",
    "[FromCardinality]": "Many",
    "[ToTable]": "Dim_Customer",
    "[ToColumn]": "customer_key",
    "[ToCardinality]": "One",
    "[IsActive]": True,
    "[ID]": 1,
}
_RELATIONSHIPS = [
    {
        "from_table": "Fact_Sales",
        "from_column": "customer_key",
        "from_cardinality": "Many",
        "to_table": "Dim_Customer",
        "to_column": "customer_key",
        "to_cardinality": "One",
        "is_active": True,
    }
]
_MEASURES = [
    {
        "measure_name": "Total Revenue",
        "table_name": "Fact_Sales",
        "expression": "SUM(Fact_Sales[Amount])",
        "description": "",
    }
]
_SCAN = {"workspaces": []}
_TABLES = {
    "Fact_Sales": {
        "columns": [{"name": "Amount", "dataType": "Double", "isHidden": False}],
        "mquery_expression": "let Source = 1 in Source",
        "measures": [
            {"name": "Total Revenue", "expression": "SUM(Fact_Sales[Amount])"}
        ],
    }
}


def _response(status: int = 200, rows: list | None = None) -> MagicMock:
    response = MagicMock()
    response.status_code = status
    response.headers = {}
    response.text = ""
    response.json.return_value = {"results": [{"tables": [{"rows": rows or []}]}]}
    return response


@pytest.fixture
def sleeps():
    with patch("src.services.powerbi.http_retry.time.sleep") as sleep:
        yield sleep


# ── the relationships query itself: retried in the shared place ─────────────────


class TestRelationshipsQueryRetry:
    def test_a_timeout_followed_by_an_answer_gives_the_relationships(self, sleeps):
        gen = PipelineConfigGeneratorTool._import_generate_config()
        steps = [
            requests.exceptions.ReadTimeout(READ_TIMEOUT),
            _response(200, [_RELATIONSHIP_ROW]),
        ]
        with patch.object(gen.requests, "post", side_effect=steps) as post:
            found = gen.extract_relationships("token", WORKSPACE, DATASET)

        assert [r["from_table"] for r in found] == ["Fact_Sales"]
        assert post.call_count == 2
        assert sleeps.call_count == 1

    def test_a_query_that_keeps_timing_out_raises_after_the_attempts(self, sleeps):
        gen = PipelineConfigGeneratorTool._import_generate_config()
        with patch.object(
            gen.requests,
            "post",
            side_effect=requests.exceptions.ReadTimeout(READ_TIMEOUT),
        ) as post:
            with pytest.raises(requests.exceptions.ReadTimeout):
                gen.extract_relationships("token", WORKSPACE, DATASET)

        assert post.call_count == http_retry.MAX_TRANSIENT_ATTEMPTS
        assert sleeps.call_count == http_retry.MAX_TRANSIENT_ATTEMPTS - 1

    def test_a_rejected_token_is_not_retried(self, sleeps):
        gen = PipelineConfigGeneratorTool._import_generate_config()
        with patch.object(gen.requests, "post", return_value=_response(401)) as post:
            with pytest.raises(RuntimeError, match="HTTP 401"):
                gen.extract_relationships("token", WORKSPACE, DATASET)

        assert post.call_count == 1
        sleeps.assert_not_called()

    def test_a_gateway_error_is_retried(self, sleeps):
        gen = PipelineConfigGeneratorTool._import_generate_config()
        steps = [_response(503), _response(200, [_RELATIONSHIP_ROW])]
        with patch.object(gen.requests, "post", side_effect=steps) as post:
            found = gen.extract_relationships("token", WORKSPACE, DATASET)

        assert len(found) == 1 and post.call_count == 2


# ── what a final failure means ───────────────────────────────────────────────────


class TestExtractionError:
    def test_failed_relationships_are_an_error_that_names_them_and_the_cause(self):
        error = extraction_error({RELATIONSHIPS: WARNING}, _MEASURES)

        assert error is not None
        assert "relationships could not be read" in error
        assert "Run it again" in error
        assert "Read timed out" in error

    def test_nothing_failed_is_no_error(self):
        assert extraction_error({}, _MEASURES) is None
        assert extraction_error({}, []) is None

    def test_measures_taken_from_the_scan_are_not_an_error(self):
        assert (
            extraction_error({MEASURES: "API 2 (Measures) failed"}, _MEASURES) is None
        )

    def test_measures_that_no_source_gave_are_an_error(self):
        error = extraction_error({MEASURES: "API 2 (Measures) failed: HTTP 401"}, [])

        assert error is not None and "measures could not be read" in error

    def test_missing_table_sources_are_degraded_and_present_ones_are_not(self):
        assert degraded_inputs({}) == [TABLE_SOURCES]
        assert degraded_inputs(_TABLES) == []


def _run_tool(*, relationships, measures, scan=None, tables=None, tmdl=None):
    """One ``_run`` with the Power BI library's calls replaced; returns (answer, persist).
    ``tmdl``: what the model definition fetch answers (default: not available)."""
    tool = PipelineConfigGeneratorTool()
    gen = tool._import_generate_config()

    def _as_effect(value):
        return {"side_effect": value} if callable(value) else {"return_value": value}

    scan_effect = (
        {"return_value": _SCAN} if scan is None else {"side_effect": RuntimeError(scan)}
    )
    with (
        patch.object(PipelineConfigGeneratorTool, "_resolve_token", return_value="t"),
        patch.object(gen, "extract_relationships", **_as_effect(relationships)),
        patch.object(gen, "extract_measures", **_as_effect(measures)),
        patch.object(gen, "trigger_admin_scan", **scan_effect),
        patch.object(gen, "parse_admin_tables", return_value=tables or {}),
        patch.object(gen, "parse_admin_expressions", return_value={}),
        patch.object(gen, "get_fabric_token", return_value="fabric"),
        patch.object(gen, "fetch_tmdl_parts", return_value=None),
        patch.object(
            gen,
            "fetch_tmdl",
            return_value=tmdl or ModelDefinition(None, "TMDL getDefinition HTTP 403"),
        ),
        patch.object(gen, "discover_report_id", return_value=None),
        # Anything not replaced above must not reach the network.
        patch("requests.post", side_effect=RuntimeError("no network in tests")),
        patch("requests.get", side_effect=RuntimeError("no network in tests")),
        patch("src.services.powerbi.http_retry.time.sleep"),
        patch.object(PipelineConfigGeneratorTool, "_persist_run") as persist,
    ):
        return json.loads(tool._run(**_KWARGS)), persist


def _timing_out(*_args, **_kwargs):
    raise requests.exceptions.ReadTimeout(READ_TIMEOUT)


class TestToolAnswer:
    def test_relationships_that_keep_failing_end_the_run_with_an_error(self):
        answer, persist = _run_tool(
            relationships=_timing_out, measures=_MEASURES, tables=_TABLES
        )

        assert set(answer) == {"error"}
        assert "relationships could not be read" in answer["error"]
        assert WARNING in answer["error"]
        persist.assert_not_called()

    def test_a_complete_extraction_is_marked_as_such(self):
        answer, persist = _run_tool(
            relationships=_RELATIONSHIPS, measures=_MEASURES, tables=_TABLES
        )

        assert "error" not in answer
        assert answer["degraded"] == []
        assert answer["relationships_json"] == _RELATIONSHIPS
        assert answer["summary"]["relationships_extracted"] == 1
        persist.assert_called_once()

    def test_a_model_without_relationships_is_complete(self):
        answer, _ = _run_tool(relationships=[], measures=_MEASURES, tables=_TABLES)

        assert "error" not in answer
        assert answer["degraded"] == []
        assert answer["relationships_json"] == []

    def test_no_table_source_from_any_tier_is_a_degraded_answer_not_an_error(self):
        answer, _ = _run_tool(
            relationships=_RELATIONSHIPS,
            measures=_MEASURES,
            scan="API 3 (Admin Scan trigger) HTTP 401: ",
        )

        assert "error" not in answer
        assert answer["degraded"] == [TABLE_SOURCES]
        assert any("API 3 (Admin Scanner) failed" in w for w in answer["warnings"])
        assert "proposed_config" in answer

    def test_measures_recovered_from_the_scan_stay_a_warning(self):
        def _rejected(*_args, **_kwargs):
            raise RuntimeError("API 2 HTTP 401")

        answer, _ = _run_tool(
            relationships=_RELATIONSHIPS, measures=_rejected, tables=_TABLES
        )

        assert "error" not in answer
        assert answer["degraded"] == []
        assert any("API 2 (Measures) failed" in w for w in answer["warnings"])
        assert answer["summary"]["measures_extracted"] == 1

    def test_a_model_definition_that_kept_failing_is_a_degraded_answer(self):
        """The live config run of 2026-12-15: the TMDL fetch failed once and the config had
        no fiscal calendar and no measure description, and looked complete."""
        failed = ModelDefinition(
            None, "TMDL getDefinition HTTP 500: busy", transient=True
        )
        answer, _ = _run_tool(
            relationships=_RELATIONSHIPS,
            measures=_MEASURES,
            tables=_TABLES,
            tmdl=failed,
        )

        assert "error" not in answer
        assert answer["degraded"] == [MODEL_DEFINITION]
        warning = next(w for w in answer["warnings"] if "definition (TMDL)" in w)
        assert "HTTP 500" in warning and "run it again" in warning

    def test_a_model_definition_not_available_is_a_warning_not_degraded(self):
        answer, _ = _run_tool(
            relationships=_RELATIONSHIPS, measures=_MEASURES, tables=_TABLES
        )

        assert answer["degraded"] == []
        assert any("definition (TMDL)" in w for w in answer["warnings"])

    def test_measures_that_no_source_gave_end_the_run_with_an_error(self):
        def _rejected(*_args, **_kwargs):
            raise RuntimeError("API 2 HTTP 401")

        answer, persist = _run_tool(
            relationships=_RELATIONSHIPS, measures=_rejected, tables={}
        )

        assert set(answer) == {"error"}
        assert "measures could not be read" in answer["error"]
        persist.assert_not_called()


# ── the metric view generator's own extraction (API mode) ───────────────────────


def _api_relationships_result(post_steps):
    result: dict[str, object] = {}
    with (
        patch("requests.post", side_effect=post_steps) as post,
        patch("src.services.powerbi.http_retry.time.sleep") as sleep,
    ):
        try:
            pbi_api_extraction._relationships_from_api(
                result, WORKSPACE, DATASET, "token", ""
            )
        except Exception as error:  # what extract_from_pbi_api records
            result[RELATIONSHIPS_ERROR_KEY] = str(error)
    return result, post, sleep


class TestGeneratorApiMode:
    def test_the_relationships_query_is_retried_after_a_timeout(self):
        result, post, sleep = _api_relationships_result(
            [
                requests.exceptions.ReadTimeout(READ_TIMEOUT),
                _response(200, [_RELATIONSHIP_ROW]),
            ]
        )

        assert len(result["relationships"]) == 1
        assert RELATIONSHIPS_ERROR_KEY not in result
        assert post.call_count == 2 and sleep.call_count == 1

    def test_a_failed_query_is_recorded_instead_of_leaving_nothing(self):
        result, post, _ = _api_relationships_result([_response(401)])

        assert "relationships" not in result
        assert "HTTP 401" in str(result[RELATIONSHIPS_ERROR_KEY])
        assert post.call_count == 1

    def test_a_failed_query_without_supplied_relationships_is_an_error(self):
        with pytest.raises(PbiExtractionError, match="Read timed out"):
            api_relationships({RELATIONSHIPS_ERROR_KEY: READ_TIMEOUT}, None)

    def test_supplied_relationships_win_and_a_failed_query_does_not_matter(self):
        supplied = json.dumps(_RELATIONSHIPS)

        assert (
            api_relationships({RELATIONSHIPS_ERROR_KEY: READ_TIMEOUT}, supplied)
            == supplied
        )
        # "[]" is what the config run hands over for a model without relationships
        assert api_relationships({RELATIONSHIPS_ERROR_KEY: READ_TIMEOUT}, "[]") == "[]"

    def test_the_api_relationships_are_used_when_none_were_supplied(self):
        assert json.loads(
            api_relationships({"relationships": _RELATIONSHIPS}, None)
        ) == (_RELATIONSHIPS)

    def test_a_model_without_relationships_is_not_an_error(self):
        assert api_relationships({"relationships": []}, None) is None
