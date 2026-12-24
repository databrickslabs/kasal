"""KasalClient against a fake server: no network, no backend import.

The crew and flow imports are in ``test_sdk_imports.py``.
"""

import httpx
import pytest

from kasal.sdk import client as client_module
from kasal.sdk.client import (
    MAX_POLL_FAILURES,
    MAX_UNSEEN_GATE_POLLS,
    TERMINAL_STATUSES,
    KasalClient,
)
from kasal.sdk.errors import ApprovalRequired, ExistsError, KasalError
from tests.unit.packaging.fake_kasal import FakeKasal

CREW_ID = "00000000-0000-4000-8000-0000000000c1"
AGENT_ID = "00000000-0000-4000-8000-0000000000a1"
TASK_ID = "00000000-0000-4000-8000-0000000000b1"
FLOW_ID = "00000000-0000-4000-8000-0000000000f1"


@pytest.fixture
def server() -> FakeKasal:
    """A server with one saved crew that can be run: one agent, one task."""
    fake = FakeKasal()
    fake.agents[AGENT_ID] = {"id": AGENT_ID, "name": "Analyst"}
    fake.tasks[TASK_ID] = {"id": TASK_ID, "name": "Analyse", "agent_id": AGENT_ID}
    fake.crews[CREW_ID] = {
        "id": CREW_ID,
        "name": "A saved crew",
        "agent_ids": [AGENT_ID],
        "task_ids": [TASK_ID],
    }
    return fake


@pytest.fixture
async def client(server: FakeKasal):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(server.handler), base_url="https://example.com"
    ) as http:
        yield KasalClient(http)


async def _no_sleep(seconds: float) -> None:
    return None


class _Pauses:
    """Stands in for asyncio.sleep and records what the wait asked for."""

    def __init__(self) -> None:
        self.seconds: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.seconds.append(seconds)


# ----------------------------------------------------------------------- errors


async def test_error_carries_status_and_detail_but_never_the_request_body(
    client, server
):
    server.fail[("POST", f"/crews/{CREW_ID}/run")] = httpx.Response(
        403, json={"detail": "Only editors may run"}
    )
    with pytest.raises(KasalError) as caught:
        await client.run_crew(CREW_ID, inputs={"client_secret": "s3cr3t-value"})
    assert caught.value.status_code == 403
    assert "Only editors may run" in str(caught.value)
    assert "s3cr3t-value" not in str(caught.value)


async def test_validation_error_drops_the_echoed_input(client, server):
    server.fail[("POST", "/executions")] = httpx.Response(
        422,
        json={
            "detail": [
                {
                    "loc": ["body", "flow_id"],
                    "msg": "bad id",
                    "input": {"client_secret": "s3cr3t-value"},
                }
            ]
        },
    )
    with pytest.raises(KasalError) as caught:
        await client.run_flow("f")
    assert "body.flow_id: bad id" in str(caught.value)
    assert "s3cr3t-value" not in str(caught.value)


async def test_unreachable_server_is_a_kasal_error_without_status():
    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(refuse), base_url="https://example.com"
    ) as http:
        with pytest.raises(KasalError) as caught:
            await KasalClient(http).status("x")
    assert caught.value.status_code is None
    assert "ConnectError" in str(caught.value)


async def test_non_json_error_body_falls_back_to_the_reason(client, server):
    server.fail[("GET", "/executions/x/status")] = httpx.Response(
        502, text="<html>bad gateway</html>"
    )
    with pytest.raises(KasalError) as caught:
        await client.status("x")
    assert caught.value.status_code == 502
    assert "<html>" not in str(caught.value)


async def test_a_redirect_is_an_error_and_not_an_answer(client, server):
    # What a proxy answers when the sign-in has expired. Read as data, this
    # would be "the server has no crews" and the import would create them all.
    server.fail[("GET", "/crews")] = httpx.Response(
        302, headers={"location": "https://example.com/login"}
    )
    with pytest.raises(KasalError, match="redirected") as caught:
        await client.find_existing(crews=["A saved crew"])
    assert caught.value.status_code == 302
    assert "sign-in" in str(caught.value)


async def test_an_error_carries_how_long_the_server_asked_to_wait(client, server):
    server.fail[("GET", "/executions/x/status")] = httpx.Response(
        429, headers={"retry-after": "7"}, json={"detail": "slow down"}
    )
    with pytest.raises(KasalError) as caught:
        await client.status("x")
    assert caught.value.retry_after == 7


@pytest.mark.parametrize("header", ["", "Wed, 21 Oct 2026 07:28:00 GMT", "-3"])
async def test_a_wait_hint_that_is_no_number_of_seconds_is_ignored(
    client, server, header
):
    server.fail[("GET", "/executions/x/status")] = httpx.Response(
        503, headers={"retry-after": header} if header else {}, json={"detail": "x"}
    )
    with pytest.raises(KasalError) as caught:
        await client.status("x")
    assert caught.value.retry_after is None


def test_exists_error_names_what_exists_and_is_a_conflict():
    error = ExistsError("crew", "Metric View Deployer", "abc")
    assert error.status_code == 409
    assert (error.kind, error.name, error.existing_id) == (
        "crew",
        "Metric View Deployer",
        "abc",
    )
    assert "'Metric View Deployer'" in str(error) and "abc" in str(error)


# ------------------------------------------------------------------------ tools


async def test_ensure_tools_enables_only_what_is_missing(client, server):
    server.enabled_tools = {"90"}
    assert await client.ensure_tools(["90", "86", "86"]) == ["86"]
    assert server.enabled_tools == {"90", "86"}
    assert ("POST", "/group-tools/90") not in server.calls


async def test_ensure_tools_takes_tool_numbers_as_well_as_strings(client, server):
    assert await client.ensure_tools([88]) == ["88"]
    assert await client.ensure_tools([88]) == []


async def test_ensure_tools_enables_a_tool_that_was_added_but_left_off(client, server):
    server.add_enables = False
    assert await client.ensure_tools(["88"]) == ["88"]
    assert ("PATCH", "/group-tools/88/enabled") in server.calls


async def test_ensure_tools_names_an_unknown_tool_before_changing_anything(
    client, server
):
    with pytest.raises(KasalError, match="tool 4242 does not exist") as caught:
        await client.ensure_tools(["86", "4242"])
    assert caught.value.status_code == 404
    assert server.enabled_tools == set()
    assert not any(path.startswith("/group-tools") for _, path in server.calls)


async def test_ensure_tools_rejects_a_title_where_an_id_belongs(client):
    with pytest.raises(KasalError, match="not a tool number"):
        await client.ensure_tools(["Pipeline Config Generator"])


async def test_ensure_tools_with_nothing_asked_calls_nothing(client, server):
    assert await client.ensure_tools([]) == []
    assert server.calls == []


async def test_ensure_tools_changes_nothing_when_all_are_enabled(client, server):
    server.enabled_tools = {"86", "90"}
    server.admin = False  # an editor: fine as long as nothing has to be enabled
    assert await client.ensure_tools(["86", "90"]) == []
    assert server.calls == [("GET", "/tools/enabled")]


async def test_ensure_tools_tells_a_non_admin_which_tools_an_admin_must_enable(
    client, server
):
    server.enabled_tools = {"90"}
    server.admin = False
    with pytest.raises(KasalError) as caught:
        await client.ensure_tools(["90", "86", "88"])
    assert caught.value.status_code == 403
    message = str(caught.value)
    assert "only a workspace admin can enable them" in message
    assert "UC Metric View Generator (86)" in message
    assert "Metric View Deployer (88)" in message
    assert "(90)" not in message  # enabled already
    assert server.enabled_tools == {"90"}


async def test_missing_tools_lists_what_is_not_enabled_and_changes_nothing(
    client, server
):
    server.enabled_tools = {"90"}
    server.admin = False
    assert await client.missing_tools(["90", 86, "88", "86"]) == ["86", "88"]
    assert server.enabled_tools == {"90"}
    assert server.calls == [("GET", "/tools/enabled")]
    assert await client.missing_tools([]) == []


# ----------------------------------------------------------- what exists already


async def test_find_existing_names_the_crews_and_the_flow_the_server_has(
    client, server
):
    server.flows["f"] = {"id": "f", "name": "Nightly"}
    found = await client.find_existing(
        crews=["A saved crew", "Not there", "A saved crew"], flow="Nightly"
    )
    assert found == ["crew 'A saved crew'", "flow 'Nightly'"]
    assert await client.find_existing(crews=["Not there"], flow="Neither") == []
    assert not any(method != "GET" for method, _ in server.calls)


async def test_find_existing_compares_names_exactly_as_the_server_does(client, server):
    # The server's lookup is an exact comparison: another case is another crew.
    assert await client.find_existing(crews=["a saved crew", "A  saved crew"]) == []


async def test_find_existing_reads_only_the_lists_it_needs(client, server):
    await client.find_existing(crews=[], flow=None)
    assert server.calls == []
    await client.find_existing(crews=["x"])
    assert server.calls == [("GET", "/crews")]


async def test_find_existing_refuses_to_choose_between_two_crews_of_one_name(
    client, server
):
    twin = "00000000-0000-4000-8000-0000000000c2"
    server.crews[twin] = {"id": twin, "name": "A saved crew"}
    with pytest.raises(KasalError, match="2 crews on this server are named") as caught:
        await client.find_existing(crews=["A saved crew"])
    assert CREW_ID in str(caught.value) and twin in str(caught.value)


# ------------------------------------------------------------------------- runs


async def test_run_crew_posts_inputs_and_model_to_the_run_route(client, server):
    assert (
        await client.run_crew(CREW_ID, inputs={"topic": "sales"}, model="some-model")
        == "run-crew-1"
    )
    assert server.bodies[-1] == (
        "POST",
        f"/crews/{CREW_ID}/run",
        {"inputs": {"topic": "sales"}, "model": "some-model"},
    )


async def test_run_crew_leaves_the_model_out_when_none_is_given(client, server):
    await client.run_crew(CREW_ID)
    assert server.bodies[-1][2] == {"inputs": {}}


async def test_run_crew_sends_its_own_time_limit(client, server):
    await client.run_crew(CREW_ID, run_timeout_seconds=10800)
    assert server.bodies[-1][2] == {"inputs": {}, "run_timeout_seconds": 10800}


async def test_run_flow_sends_its_own_time_limit(client, server):
    await client.run_flow(FLOW_ID, run_timeout_seconds=7200)
    assert server.bodies[-1][2]["run_timeout_seconds"] == 7200


async def test_run_crew_reports_an_id_the_server_refuses(client):
    with pytest.raises(KasalError) as caught:
        await client.run_crew("not-a-uuid")
    assert caught.value.status_code == 422
    with pytest.raises(KasalError) as caught:
        await client.run_crew("00000000-0000-4000-8000-00000000dead")
    assert caught.value.status_code == 404


async def test_run_crew_reports_what_the_run_route_refuses(client, server):
    with pytest.raises(KasalError, match="engine settings: process") as caught:
        await client.run_crew(CREW_ID, inputs={"process": "hierarchical"})
    assert caught.value.status_code == 400
    del server.tasks[TASK_ID]
    with pytest.raises(KasalError, match="no longer exists") as caught:
        await client.run_crew(CREW_ID)
    assert caught.value.status_code == 400
    assert server.runs == []


async def test_run_flow_sends_the_saved_flow_without_nodes(client, server):
    assert await client.run_flow(FLOW_ID, inputs={"a": 1}) == "run-flow-1"
    body = server.bodies[-1][2]
    assert body == {
        "execution_type": "flow",
        "flow_id": FLOW_ID,
        "inputs": {"a": 1},
        "agents_yaml": {},
        "tasks_yaml": {},
    }


async def test_a_start_without_an_execution_id_is_an_error(client, server):
    server.fail[("POST", "/executions")] = httpx.Response(
        200, json={"status": "RUNNING"}
    )
    with pytest.raises(KasalError, match="started no run"):
        await client.run_flow(FLOW_ID)


# ------------------------------------------------------------------------- wait


async def test_wait_reports_each_status_change_and_returns_the_record(client, server):
    server.statuses = ["pending", "RUNNING", "RUNNING", "COMPLETED"]
    seen: list[str] = []
    record = await client.wait(
        "run-1", poll_seconds=0, on_status=seen.append, sleep=_no_sleep
    )
    assert seen == ["PENDING", "RUNNING", "COMPLETED"]
    assert record["result"] == {"ok": 1}


def test_a_rejected_gate_is_a_final_status():
    assert "REJECTED" in TERMINAL_STATUSES


async def test_wait_ends_when_an_approval_gate_is_rejected(client, server):
    server.statuses = ["RUNNING", "WAITING_FOR_APPROVAL", "REJECTED"]
    server.pending_approval = None  # rejected by someone else, or timed out
    record = await client.wait("run-1", poll_seconds=0, sleep=_no_sleep)
    assert record["status"] == "REJECTED"


async def test_wait_stops_at_an_approval_gate_unless_told_to_approve(client, server):
    server.statuses = ["RUNNING", "WAITING_FOR_APPROVAL"]
    server.pending_approval = {"id": 7}
    with pytest.raises(ApprovalRequired) as caught:
        await client.wait("run-1", poll_seconds=0, sleep=_no_sleep)
    assert caught.value.execution_id == "run-1" and caught.value.approval_ids == (7,)
    assert server.approved == []
    assert server.stop_requests == []  # the run stays, to be approved in the UI


async def test_wait_approves_a_gate_once_and_carries_on(client, server):
    server.statuses = [
        "WAITING_FOR_APPROVAL",
        "WAITING_FOR_APPROVAL",
        "RUNNING",
        "COMPLETED",
    ]
    server.pending_approval = {"id": 7}
    record = await client.wait(
        "run-1", poll_seconds=0, auto_approve=True, sleep=_no_sleep
    )
    assert server.approved == [7]
    assert record["status"] == "COMPLETED"
    approve = next(b for b in server.bodies if b[1].endswith("/approve"))
    assert set(approve[2]) == {"comment"}  # the route forbids any other field


async def test_wait_reports_an_approval_the_server_refuses(client, server):
    server.statuses = ["WAITING_FOR_APPROVAL"]
    server.pending_approval = {"id": 7}
    server.fail[("POST", "/hitl/approvals/7/approve")] = httpx.Response(
        403, json={"detail": "not yours to approve"}
    )
    with pytest.raises(KasalError, match="not yours to approve") as caught:
        await client.wait("run-1", poll_seconds=0, auto_approve=True, sleep=_no_sleep)
    assert caught.value.status_code == 403


async def test_an_approval_someone_else_decided_first_does_not_end_the_wait(
    client, server
):
    # Approved in the UI between this client reading the gate and answering it:
    # the route says 409, and the run carries on.
    server.statuses = ["WAITING_FOR_APPROVAL", "WAITING_FOR_APPROVAL", "COMPLETED"]
    server.pending_approval = {"id": 7}
    server.decided.add(7)
    record = await client.wait(
        "run-1", poll_seconds=0, auto_approve=True, sleep=_no_sleep
    )
    assert record["status"] == "COMPLETED"
    assert server.approved == []  # this client's answer was not the one that counted
    assert server.calls.count(("POST", "/hitl/approvals/7/approve")) == 1


@pytest.mark.parametrize("status", [404, 410])
async def test_an_approval_that_is_gone_does_not_end_the_wait(client, server, status):
    server.statuses = ["WAITING_FOR_APPROVAL", "REJECTED"]
    server.pending_approval = {"id": 7}
    server.fail[("POST", "/hitl/approvals/7/approve")] = httpx.Response(
        status, json={"detail": "gone"}
    )
    record = await client.wait(
        "run-1", poll_seconds=0, auto_approve=True, sleep=_no_sleep
    )
    assert record["status"] == "REJECTED"


@pytest.mark.parametrize("auto_approve", [False, True])
async def test_a_gate_the_caller_cannot_see_ends_the_wait_with_an_explanation(
    client, server, auto_approve
):
    # The run says it waits, and the server never shows this caller an approval.
    server.statuses = ["WAITING_FOR_APPROVAL"]
    server.pending_approval = None
    with pytest.raises(ApprovalRequired, match="no approval to give") as caught:
        await client.wait(
            "run-1", poll_seconds=0, auto_approve=auto_approve, sleep=_no_sleep
        )
    assert caught.value.approval_ids == ()
    assert server.calls.count(("GET", "/hitl/execution/run-1")) == (
        MAX_UNSEEN_GATE_POLLS + 1
    )
    assert server.stop_requests == []


async def test_a_gate_seen_a_poll_late_is_not_taken_for_an_unseen_one(client, server):
    server.statuses = (
        ["WAITING_FOR_APPROVAL"] * MAX_UNSEEN_GATE_POLLS
        + [
            "RUNNING",
            "WAITING_FOR_APPROVAL",
        ]
        * MAX_UNSEEN_GATE_POLLS
        + ["COMPLETED"]
    )
    server.pending_approval = None
    record = await client.wait("run-1", poll_seconds=0, sleep=_no_sleep)
    assert record["status"] == "COMPLETED"  # the count starts again after a resume


async def test_wait_treats_too_many_requests_as_a_pause_and_not_a_refusal(
    client, server
):
    server.statuses = [
        "RUNNING",
        httpx.Response(429, headers={"retry-after": "9"}, json={"detail": "slow"}),
        httpx.Response(429, headers={"retry-after": "9000"}, json={"detail": "slow"}),
        "COMPLETED",
    ]
    pauses = _Pauses()
    record = await client.wait("run-1", poll_seconds=2, sleep=pauses)
    assert record["status"] == "COMPLETED"
    # the server's own number is honoured, and a silly one is capped
    assert pauses.seconds == [2, 9, 120]


async def test_wait_rides_out_polls_that_fail_and_backs_off(client, server):
    blip = httpx.Response(502, text="bad gateway")
    server.statuses = [
        "RUNNING",
        blip,
        httpx.ConnectError("dropped"),
        "RUNNING",
        "COMPLETED",
    ]
    pauses = _Pauses()
    record = await client.wait("run-1", poll_seconds=2, sleep=pauses)
    assert record["status"] == "COMPLETED"
    # normal pause, then longer ones after each failure, then normal again
    assert pauses.seconds == [2, 4, 8, 2]


async def test_wait_gives_up_after_too_many_failed_polls_in_a_row(client, server):
    server.statuses = ["RUNNING", httpx.Response(503, json={"detail": "unavailable"})]
    pauses = _Pauses()
    with pytest.raises(KasalError) as caught:
        await client.wait("run-1", poll_seconds=1, sleep=pauses)
    message = str(caught.value)
    assert f"after {MAX_POLL_FAILURES} polls in a row failed" in message
    assert "was not stopped" in message
    assert caught.value.status_code == 503
    assert server.calls.count(("GET", "/executions/run-1/status")) == (
        1 + MAX_POLL_FAILURES
    )
    assert max(pauses.seconds) <= 30
    assert server.stop_requests == []


async def test_wait_does_not_retry_a_refusal(client, server):
    server.statuses = [httpx.Response(404, json={"detail": "Execution not found"})]
    with pytest.raises(KasalError, match="Execution not found"):
        await client.wait("run-1", poll_seconds=0, sleep=_no_sleep)
    assert server.calls.count(("GET", "/executions/run-1/status")) == 1


async def test_wait_times_out_and_says_the_server_is_stopping_the_run(client, server):
    server.statuses = ["RUNNING"]
    with pytest.raises(TimeoutError, match="the server is stopping it"):
        await client.wait("run-1", poll_seconds=0, timeout_seconds=0, sleep=_no_sleep)
    assert server.stopped == ["run-1"]


@pytest.mark.parametrize("status", ["PENDING", "WAITING_FOR_APPROVAL"])
async def test_wait_times_out_and_says_a_run_that_is_not_running_was_not_stopped(
    client, server, status
):
    server.statuses = [status]
    server.pending_approval = None
    with pytest.raises(TimeoutError) as caught:
        await client.wait("run-1", poll_seconds=0, timeout_seconds=0, sleep=_no_sleep)
    message = str(caught.value)
    assert f"did not stop it because its status is {status}" in message
    assert "may still start or continue" in message
    assert server.stop_requests == ["run-1"] and server.stopped == []


async def test_wait_still_reports_the_timeout_when_the_stop_fails(client, server):
    server.statuses = ["RUNNING"]
    server.fail[("POST", "/executions/run-1/stop")] = httpx.Response(
        500, json={"detail": "boom"}
    )
    with pytest.raises(TimeoutError, match="the request to stop it failed"):
        await client.wait("run-1", poll_seconds=0, timeout_seconds=0, sleep=_no_sleep)


# --------------------------------------------------------------- reading a run


async def test_traces_are_empty_for_a_run_without_any(client, server):
    server.fail[("GET", "/traces/job/none")] = httpx.Response(
        404, json={"detail": "no traces"}
    )
    assert await client.traces("none") == []
    assert await client.traces("run-1") == [{"id": 1, "event_type": "x"}]


async def test_traces_are_read_past_the_routes_default_of_100(client, server):
    server.trace_rows = [{"id": i} for i in range(1, 251)]
    rows = await client.traces("run-1")
    assert [row["id"] for row in rows] == list(range(1, 251))


async def test_traces_are_read_page_by_page(client, server, monkeypatch):
    monkeypatch.setattr(client_module, "_TRACE_PAGE", 100)
    server.trace_rows = [{"id": i} for i in range(1, 251)]
    rows = await client.traces("run-1")
    assert [row["id"] for row in rows] == list(range(1, 251))
    offsets = [q["offset"] for path, q in server.queries if path.startswith("/traces")]
    assert offsets == ["0", "100", "200"]


async def test_history_returns_every_row_once_from_a_route_that_does_not_page(
    client, server
):
    # 230 rows: more than a page, and the route returns all of them every time
    server.history_rows = [{"id": i} for i in range(230)]
    rows = await client.history("run-1")
    assert [row["id"] for row in rows] == list(range(230))
    assert server.calls.count(("GET", "/api/converters/history")) == 2


async def test_history_of_a_run_with_exactly_one_page_ends(client, server):
    server.history_rows = [{"id": i} for i in range(100)]
    assert len(await client.history("run-1")) == 100


async def test_history_rows_without_an_id_are_not_repeated(client, server):
    server.history_rows = [{"target_format": "uc_metrics", "n": i} for i in range(150)]
    assert len(await client.history("run-1")) == 150


async def test_history_of_a_run_that_stored_nothing_is_empty(client, server):
    assert await client.history("run-1") == []
    query = server.queries[-1][1]
    assert query["execution_id"] == "run-1"


async def test_stop_asks_for_a_graceful_stop_and_returns_the_answer(client, server):
    server.current_status = "RUNNING"
    answer = await client.stop("run-9")
    assert server.bodies[-1][2]["stop_type"] == "graceful"
    assert server.stopped == ["run-9"]
    assert answer["status"] == "STOPPING"


async def test_stop_of_a_queued_run_reports_that_nothing_was_stopped(client, server):
    server.current_status = "PENDING"
    answer = await client.stop("run-9")
    assert answer["status"] == "PENDING"
    assert server.stopped == []


async def test_an_answer_of_the_wrong_shape_is_a_kasal_error_not_a_crash():
    """A server answering a list where an object is due must not raise AttributeError."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[1, 2])

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://example.com"
    ) as http:
        with pytest.raises(KasalError, match="not an object"):
            await KasalClient(http).missing_tools(["90"])
        with pytest.raises(KasalError, match="not an object"):
            await KasalClient(http).status("run-1")
        with pytest.raises(KasalError, match="not an object"):
            await KasalClient(http).execution("run-1")


@pytest.mark.parametrize(
    "enabled, tools, call",
    [
        ("not an object", [], "missing_tools"),
        ({"tools": "not a list"}, [], "missing_tools"),
        ({"tools": [{"name": "no id"}]}, [], "missing_tools"),
        ({"tools": []}, "not a list", "ensure_tools"),
        ({"tools": []}, [{"name": "no id"}], "ensure_tools"),
    ],
)
async def test_a_garbage_tool_list_is_a_kasal_error(enabled, tools, call):
    answers = {"/api/v1/tools/enabled": enabled, "/api/v1/tools": tools}

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answers[request.url.path])

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(handler), base_url="https://example.com"
    ) as http:
        kasal = KasalClient(http)
        with pytest.raises(KasalError):
            await getattr(kasal, call)(["90"])
