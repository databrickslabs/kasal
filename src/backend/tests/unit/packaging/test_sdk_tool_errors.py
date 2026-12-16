"""Which tool answers count as a failure, from literal copies of what the tools return."""

import json

import pytest

from kasal.sdk.tool_errors import (
    CATCH_ALL_VIEW,
    real_views,
    tool_errors,
    trace_tool_answers,
    unwrapped,
)

YAML_SALES = "version: 1.1\nsource: main.sales.fact_sales\n"


def _ucmv_answer(**extra) -> dict:
    return {
        "yaml": {"ucm_fact_sales": YAML_SALES},
        "sql": {"ucm_fact_sales": "CREATE OR REPLACE VIEW ..."},
        "stats": {"views": 1},
        **extra,
    }


# Each answer below is what the named tool returns, key for key.

DEPLOYER_NO_WAREHOUSE = {"error": "warehouse_id is required for mode 'verify'"}
DEPLOYER_NO_SPECS = {
    "error": "No metric view specs found — ucmv_output not injected and no yaml_specs_json provided"
}
DEPLOYER_DEPLOY = {
    "deployment_results": {
        "ucm_fact_sales": {
            "status": "deployed",
            "view_name": "main.ucmv.ucm_fact_sales",
        },
        "ucm_fact_stock": {
            "status": "error",
            "view_name": "main.ucmv.ucm_fact_stock",
            "message": "warehouse_id is required",
            "http_status": None,
        },
        "ucm_fact_cost": {
            "status": "deployed_incomplete",
            "view_name": "main.ucmv.ucm_fact_cost",
            "message": "Metric view deployed but exposes 0 of 12 declared measures — YAML likely truncated",
        },
        "ucm_fact_plan": {
            "status": "deployed_grants_incomplete",
            "view_name": "main.ucmv.ucm_fact_plan",
            "message": "direct grants not fully re-applied after redeploy; see grants",
        },
        "ucm_fact_held": {
            "status": "skipped",
            "message": "below the reconciliation bar",
        },
    },
    "summary": {"total": 5, "deployed": 1, "errors": 1, "dry_run": False},
    "yaml": {"ucm_fact_sales": YAML_SALES},
}
DEPLOYER_DRY_RUN = {
    "deployment_results": {
        "ucm_fact_sales": {
            "status": "validated",
            "view_name": "main.ucmv.ucm_fact_sales",
            "yaml_lines": 3,
            "dry_run": True,
        }
    },
    "summary": {"total": 1, "validated": 1, "errors": 0, "dry_run": True},
    "yaml": {"ucm_fact_sales": YAML_SALES},
}
DEPLOYER_CHECK = {
    "mode": "check",
    "results": {
        "ucm_fact_sales": {"status": "failing", "view_name": "v", "failing": 2},
        "ucm_fact_stock": {
            "status": "error",
            "view_name": "w",
            "message": "YAML is not a mapping",
        },
    },
    "summary": {"total": 2, "failing": 1, "error": 1},
    "yaml": {},
}
GENERATOR_INPUT_ERROR = {
    "error": "PBI input validation failed: workspace_id is not a GUID"
}
GENERATOR_NO_VIEWS = {
    "yaml": {},
    "sql": {},
    "stats": {"tables": 0},
    "views_generated": 0,
    "zero_view_diagnosis": {
        "case": "no_sources",
        "reason": "No table has a source query.",
        "recommended_action": "Pass the admin service principal so M-queries can be read.",
        "signals": {"has_source": False, "resolvable_measures": 0},
    },
}
CONFIG_GENERATOR_LOGIN = {
    "error": "The client secret was rejected by Entra ID (AADSTS7000215)"
}
CONFIG_GENERATOR_OK = {
    "proposed_config": {"catalog": "main"},
    "enrichment_log": [
        {
            "tier": "P2",
            "key": "filter_sets",
            "status": "error",
            "detail": "warehouse enrichment failed: timeout",
        },
        {
            "tier": "P3",
            "key": "fact_join_map",
            "status": "skipped",
            "detail": "no cross-fact merge detected (no LLM call)",
        },
    ],
}
VALIDATOR_VERDICTS = {
    "summary": {"total_evaluated": 3, "total_invalid": 1, "total_review": 1},
    "per_table": {
        "ucm_fact_sales": {"valid": 1, "invalid": 1, "review": 1},
        "ucm_fact_stock": {"error": "definitions file could not be read"},
        "ucm_fact_cost": {"skipped": "no measures"},
    },
    "attention": [{"measure": "Margin", "status": "INVALID"}],
}


@pytest.mark.parametrize(
    "answer, expected",
    [
        (DEPLOYER_NO_WAREHOUSE, ["warehouse_id is required for mode 'verify'"]),
        (DEPLOYER_NO_SPECS, [DEPLOYER_NO_SPECS["error"]]),
        (
            DEPLOYER_DEPLOY,
            [
                "ucm_fact_stock: warehouse_id is required",
                "ucm_fact_cost: Metric view deployed but exposes 0 of 12 declared measures — YAML likely truncated",
                "ucm_fact_plan: direct grants not fully re-applied after redeploy; see grants",
            ],
        ),
        (DEPLOYER_DRY_RUN, []),
        (DEPLOYER_CHECK, ["ucm_fact_stock: YAML is not a mapping"]),
        (GENERATOR_INPUT_ERROR, [GENERATOR_INPUT_ERROR["error"]]),
        (
            GENERATOR_NO_VIEWS,
            [
                "no metric view was generated: No table has a source query. "
                "Pass the admin service principal so M-queries can be read."
            ],
        ),
        (CONFIG_GENERATOR_LOGIN, [CONFIG_GENERATOR_LOGIN["error"]]),
        (CONFIG_GENERATOR_OK, []),
        (VALIDATOR_VERDICTS, ["ucm_fact_stock: definitions file could not be read"]),
        (_ucmv_answer(zero_view_diagnosis=None), []),
        ("All done.", []),
        (None, []),
    ],
)
def test_tool_errors_recognises_what_the_tools_return(answer, expected):
    assert tool_errors(answer) == expected
    # the same answer as the run record carries it: text inside one key
    if isinstance(answer, dict):
        assert tool_errors({"content": json.dumps(answer)}) == expected


# The Genie space generator's answer when the API refuses the space (live round 3: the run
# ended COMPLETED, exit 0, with no space created).
GENIE_HTTP_ERROR = {
    "error": "Genie API returned HTTP 403",
    "detail": '{"error_code":"PERMISSION_DENIED","message":"Table x does not exist."}',
    "payload_sent": {"title": "Sales", "serialized_space": "{}"},
}
GENIE_OK = {
    "space_id": "01ef",
    "url": "https://example.com/genie/rooms/01ef",
    "operation": "created",
    "table_count": 2,
}


@pytest.mark.parametrize(
    "answer, expected",
    [
        (
            GENIE_HTTP_ERROR,
            [
                "Genie API returned HTTP 403: "
                '{"error_code":"PERMISSION_DENIED","message":"Table x does not exist."}'
            ],
        ),
        (
            {"success": False, "error": "warehouse_id is required for SQL checks"},
            ["warehouse_id is required for SQL checks"],
        ),
        (
            {"ok": False, "error": "boom", "message": "the view is gone"},
            ["boom: the view is gone"],
        ),
        (
            {"error": "HTTP 403", "hint": "deploy them first", "detail": "no table"},
            ["HTTP 403 (deploy them first): no table"],
        ),
        (GENIE_OK, []),
        # an answer that merely carries an "error" field is not a failure
        ({**GENIE_OK, "error": None}, []),
        ({"success": True, "error": "a retried call failed first"}, []),
        ({"error": "drift found", "summary": {"views": 2}, "views": []}, []),
        ({"error": "", "detail": "x"}, []),
        # a nested error with explanation is a part of an answer, not the answer
        ({"steps": [{"error": "x", "detail": "y"}], "space_id": "01ef"}, []),
    ],
)
def test_an_error_answer_with_its_explanation_is_a_failure(answer, expected):
    assert tool_errors(answer) == expected
    assert tool_errors({"content": json.dumps(answer)}) == expected


def test_a_best_effort_draft_is_not_an_empty_generation():
    drafted = {**GENERATOR_NO_VIEWS, "yaml": {"draft": "a: 1"}}
    assert tool_errors(drafted) == []


def test_a_tool_error_inside_a_flow_result_is_found_and_named():
    flow = {
        "crews": [
            {"name": "config", "output": json.dumps(CONFIG_GENERATOR_OK)},
            {"name": "deploy", "output": json.dumps(DEPLOYER_NO_WAREHOUSE)},
        ]
    }
    assert tool_errors(flow) == ["output: warehouse_id is required for mode 'verify'"]


# ------------------------------------------------------ nothing was deployed
# metric_view_deployer_tool._deploy_one: a view whose definition is empty or
# whose source is still a TODO returns exactly these entries.

DEPLOYER_ALL_SKIPPED = {
    "deployment_results": {
        "ucm_fact_sales": {
            "status": "skipped",
            "message": "no metric view: the source is still a TODO placeholder",
        },
        "ucm_fact_stock": {
            "status": "skipped",
            "message": "no metric view: empty YAML (a table without measures)",
        },
    },
    "summary": {
        "total": 2,
        "validated": 0,
        "deployed": 0,
        "deployed_incomplete": 0,
        "deployed_grants_incomplete": 0,
        "skipped": 2,
        "errors": 0,
        "dry_run": False,
    },
    "yaml": {"ucm_fact_sales": "source: TODO\n", "ucm_fact_stock": ""},
}


def test_a_deploy_in_which_every_view_was_skipped_is_a_failure():
    assert tool_errors(DEPLOYER_ALL_SKIPPED) == [
        "no view was deployed: all 2 were skipped "
        "(no metric view: the source is still a TODO placeholder; "
        "no metric view: empty YAML (a table without measures))"
    ]


def test_one_skipped_view_beside_a_deployed_one_is_a_result_to_read():
    answer = json.loads(json.dumps(DEPLOYER_ALL_SKIPPED))
    answer["deployment_results"]["ucm_fact_stock"] = {
        "status": "deployed",
        "view_name": "main.ucmv.ucm_fact_stock",
    }
    assert tool_errors(answer) == []


def test_a_skipped_view_beside_a_failed_one_reports_the_failure_only():
    answer = json.loads(json.dumps(DEPLOYER_ALL_SKIPPED))
    answer["deployment_results"]["ucm_fact_stock"] = {
        "status": "error",
        "message": "warehouse_id is required",
    }
    assert tool_errors(answer) == ["ucm_fact_stock: warehouse_id is required"]


def test_a_check_in_which_views_were_skipped_is_not_a_deploy():
    """`results` is the inspection modes' key; skipped there is a verdict."""
    answer = {
        "mode": "check",
        "results": {"ucm_fact_sales": {"status": "skipped", "message": "no measures"}},
    }
    assert tool_errors(answer) == []


def test_a_deploy_without_any_view_has_nothing_to_judge():
    assert tool_errors({"deployment_results": {}, "summary": {"total": 0}}) == []


# ------------------------------------------------------------ the catch-all
# uc_metric_view_generator_tool: when nothing generated, `zero_view_diagnosis`
# is set, and the worklist of unplaced measures is still added to `yaml`.

GENERATOR_ONLY_THE_WORKLIST = {
    "yaml": {"none_allocated_measures": "source: TODO\nmeasures: []\n"},
    "sql": {},
    "views_generated": 0,
    "zero_view_diagnosis": {
        "case": "no_sources",
        "reason": "No table has a source query.",
        "recommended_action": "Pass the admin service principal.",
    },
}


def test_the_worklist_of_unplaced_measures_is_not_a_generated_view():
    assert CATCH_ALL_VIEW == "none_allocated_measures"
    assert tool_errors(GENERATOR_ONLY_THE_WORKLIST) == [
        "no metric view was generated: No table has a source query. "
        "Pass the admin service principal."
    ]
    assert real_views(GENERATOR_ONLY_THE_WORKLIST["yaml"]) == {}
    assert real_views({"a": "x", CATCH_ALL_VIEW: "y"}) == {"a": "x"}
    assert real_views(None) == {}


def test_a_generation_with_views_and_a_worklist_is_fine():
    answer = _ucmv_answer(zero_view_diagnosis=None)
    answer["yaml"][CATCH_ALL_VIEW] = "source: TODO\n"
    assert tool_errors(answer) == []


# ------------------------------------------------------- answers in the trace


def _tool_trace(tool: str, content, *, task: str = "t1", operation="tool_finished"):
    extra = {"tool_name": tool, "task_id": task}
    if operation:
        extra["operation"] = operation
    return {
        "event_type": "tool_usage",
        "event_context": f"tool:{tool}",
        "output": {"content": content, "extra_data": extra},
        "trace_metadata": dict(extra),
    }


def test_the_answers_of_finished_tool_calls_are_read_from_the_trace():
    traces = [
        {"event_type": "llm_call", "output": {"content": json.dumps({"error": "x"})}},
        _tool_trace("Pipeline Config Generator", "{}", operation="tool_started"),
        _tool_trace("Pipeline Config Generator", json.dumps(CONFIG_GENERATOR_OK)),
        _tool_trace("Metric View Deployer", json.dumps(DEPLOYER_NO_WAREHOUSE)),
        _tool_trace("Search", "three results in prose"),
    ]
    answers, unreadable = trace_tool_answers(traces)
    assert answers == [CONFIG_GENERATOR_OK, DEPLOYER_NO_WAREHOUSE]
    assert unreadable == []


def test_a_call_that_was_repeated_counts_with_its_last_answer():
    traces = [
        _tool_trace("Metric View Deployer", json.dumps(DEPLOYER_NO_WAREHOUSE)),
        _tool_trace("Metric View Deployer", json.dumps(DEPLOYER_DRY_RUN)),
        # the same tool in another task is another call
        _tool_trace("Metric View Deployer", json.dumps(DEPLOYER_NO_SPECS), task="t2"),
    ]
    answers, _ = trace_tool_answers(traces)
    assert answers == [DEPLOYER_DRY_RUN, DEPLOYER_NO_SPECS]


def test_an_answer_the_trace_holds_only_in_part_is_named():
    whole = json.dumps(DEPLOYER_DEPLOY)
    traces = [
        _tool_trace("Metric View Deployer", whole[:120]),
        _tool_trace("UC Metric View Generator", "[1, 2"),
    ]
    answers, unreadable = trace_tool_answers(traces)
    assert answers == [] and unreadable == ["Metric View Deployer"]


def test_a_tool_row_without_operation_or_metadata_is_still_read():
    trace = {
        "event_type": "tool_usage",
        "event_context": "tool:Metric View Deployer",
        "output": json.dumps(DEPLOYER_NO_WAREHOUSE),
    }
    answers, unreadable = trace_tool_answers([trace, {"event_type": "tool_usage"}])
    assert answers == [DEPLOYER_NO_WAREHOUSE] and unreadable == []


def test_unwrapped_peels_text_and_single_key_wrapping():
    inner = {"yaml": {}, "sql": {}}
    assert unwrapped({"content": json.dumps(inner)}) == inner
    assert unwrapped(json.dumps({"content": json.dumps(inner)})) == inner
    assert unwrapped("plain") == "plain"
    assert unwrapped({"a": 1, "b": 2}) == {"a": 1, "b": 2}
    assert unwrapped({"only": "text"}) == {"only": "text"}
    # wrapping deeper than anything a tool produces ends without looping
    deep: object = inner
    for _ in range(12):
        deep = {"content": json.dumps(deep)}
    assert isinstance(unwrapped(deep), dict)


def test_nesting_deeper_than_any_tool_answer_is_not_followed():
    deep: object = {"error": "buried"}
    for index in range(10):
        deep = {f"level{index}": deep, "other": 1}
    assert tool_errors(deep) == []
