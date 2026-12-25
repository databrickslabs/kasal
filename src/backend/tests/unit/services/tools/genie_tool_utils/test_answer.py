"""The labelled Genie answer (question, SQL, answer, table, follow-ups)."""

from src.services.tools.genie_tool_utils.answer import (
    AnswerContext,
    format_genie_answer,
)


def _result(rows, columns=("region", "total")):
    return {
        "statement_response": {
            "manifest": {"schema": {"columns": [{"name": c} for c in columns]}},
            "result": {
                "data_typed_array": [
                    {"values": [{"str": v} for v in row]} for row in rows
                ]
            },
        }
    }


def test_sections_appear_in_the_documented_order():
    message = {
        "attachments": [
            {"query": {"description": "Totals by region"}},
            {"text": {"content": "EMEA leads."}},
            {"suggested_questions": {"questions": ["Why?", "", "By month?"]}},
        ]
    }
    text = format_genie_answer(
        message,
        _result([["EMEA", "5"]]),
        AnswerContext(
            question="Which region leads?",
            generated_sql="SELECT 1",
            conversation_url="https://example.com/genie/rooms/s",
        ),
    )
    order = [
        "Question:\nWhich region leads?",
        "What the query does:\nTotals by region",
        "SQL Query:\nSELECT 1",
        "Answer:\nEMEA leads.",
        "Query Results:",
        "| region | total |",
        "| EMEA | 5 |",
        "Suggested follow-up questions:\n- Why?\n- By month?",
        "Open in Genie: https://example.com/genie/rooms/s",
    ]
    positions = [text.index(part) for part in order]
    assert positions == sorted(positions)
    assert "Query returned" not in text  # an answer makes the row count redundant


def test_rows_are_capped_and_the_cap_is_explained():
    rows = [[f"r{i}", str(i)] for i in range(3)]
    text = format_genie_answer({}, _result(rows), AnswerContext(max_result_rows=2))
    assert "Query returned 3 rows." in text
    assert "| r1 | 1 |" in text and "| r2 | 2 |" not in text
    assert "Showing first 2 of 3 rows." in text


def test_genies_row_count_wins_over_the_returned_rows():
    message = {
        "attachments": [
            {
                "query": {
                    "query_result_metadata": {"row_count": 900, "is_truncated": True}
                }
            }
        ]
    }
    text = format_genie_answer(message, _result([["a", "1"]]), AnswerContext())
    assert "Query returned 900 rows." in text
    assert "Showing first 200 of 900 rows." in text


def test_cells_are_escaped_and_missing_headers_are_numbered():
    result = _result([["a|b", "line\nbreak"]], columns=())
    text = format_genie_answer({}, result, AnswerContext())
    assert "| col0 | col1 |" in text
    assert "| a\\|b | line break |" in text


def test_nothing_to_say():
    assert format_genie_answer({}, None, AnswerContext()) == "No response content found"
