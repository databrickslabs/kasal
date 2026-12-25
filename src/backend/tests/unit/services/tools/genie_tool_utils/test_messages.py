"""Reading Genie API replies (ids, statuses, SQL, rows)."""

import pytest

from src.services.tools.genie_tool_utils.messages import (
    FAILED_STATUSES,
    conversation_id_of,
    failure_answer,
    genie_room_url,
    has_meaningful_text,
    has_query_rows,
    message_id_of,
    query_statements,
    status_text,
)


@pytest.mark.parametrize(
    "data,expected",
    [
        ({"message_id": "m1", "id": "x"}, "m1"),
        ({"id": "m2", "message": {"id": "x"}}, "m2"),
        ({"message": {"id": "m3"}}, "m3"),
        ({"message": {}}, None),
        ({}, None),
    ],
)
def test_message_id_is_read_from_any_api_version(data, expected):
    assert message_id_of(data) == expected


@pytest.mark.parametrize(
    "data,expected",
    [
        ({"conversation_id": "c1", "conversation": {"id": "x"}}, "c1"),
        ({"conversation": {"id": "c2"}}, "c2"),
        ({"id": "not-a-conversation"}, None),
    ],
)
def test_conversation_id_is_read_from_any_api_version(data, expected):
    assert conversation_id_of(data) == expected


def test_status_text_names_known_and_unknown_statuses():
    assert status_text("IN_PROGRESS") == "Processing your question..."
    assert status_text("SOMETHING") == "Status: SOMETHING"
    assert status_text(None) == "Status: None"


def test_failure_answer_adds_genies_own_error():
    assert set(FAILED_STATUSES) == {"FAILED", "CANCELLED", "QUERY_RESULT_EXPIRED"}
    plain = failure_answer("CANCELLED", {})
    assert plain == "Query was cancelled by the system or user."
    detailed = failure_answer("FAILED", {"error": {"error": "TABLE_NOT_FOUND"}})
    assert detailed.endswith("\nGenie error: TABLE_NOT_FOUND")


def test_query_statements_keep_every_query_attachment_in_order():
    message = {
        "attachments": [
            {"text": {"content": "hi"}},
            {"query": {"statement": "SELECT 1"}},
            {"query": {"query": "SELECT 2"}},
            {"query": {}},
        ]
    }
    assert query_statements(message) == ["SELECT 1", "SELECT 2", None]
    assert query_statements({}) == []


def test_meaningful_text_ignores_an_echo_of_the_question():
    echo = {"attachments": [{"text": {"content": " Revenue? "}}]}
    answer = {"attachments": [{"text": {"content": "It is 5"}}]}
    assert not has_meaningful_text(echo, "Revenue?")
    assert has_meaningful_text(answer, "Revenue?")
    assert not has_meaningful_text({}, "Revenue?")


def test_query_rows_need_at_least_one_row():
    rows = {"statement_response": {"result": {"data_typed_array": [{"values": []}]}}}
    empty = {"statement_response": {"result": {"data_typed_array": []}}}
    assert has_query_rows(rows)
    assert not has_query_rows(empty)
    assert not has_query_rows({"statement_response": {}})
    assert not has_query_rows(None)


def test_room_url_adds_a_scheme_only_when_missing():
    assert (
        genie_room_url("https://example.com", "s1")
        == "https://example.com/genie/rooms/s1"
    )
    assert genie_room_url("example.com", "s1") == "https://example.com/genie/rooms/s1"
