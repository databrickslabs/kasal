"""A join of a number key to a text key is reported in the generator's answer (not rewritten).

Made-up shop: the fact stores the company code as a number (572), the company dimension as
zero-padded text (0572). Joined as they are, the codes match nothing.
"""

import json
from types import SimpleNamespace

from src.services.tools.uc_metric_view_generator_utils.join_key_types import (
    answer_notes,
    column_types,
    join_key_type_warnings,
)

YAML = """version: '1.1'
source: tgt.ucmv.src_fact_sales
joins:
  - name: dim_company
    source: tgt.ucmv.src_dim_company
    "on": source.company_code = dim_company.company_code
  - name: dim_padded
    source: tgt.ucmv.src_dim_padded
    "on": LPAD(source.company_code, 4, '0') = dim_padded.company_code
measures:
  - name: amount
    expr: SUM(source.amount)
"""
JKM = {
    "Dim_Company": {"alias": "dim_company", "join_key": "company_code"},
    "Dim_Padded": {"alias": "dim_padded", "join_key": "company_code"},
}
TYPES = {
    "Fact_Sales": [{"name": "company_code", "type": "bigint"}],
    "Dim_Company": [{"name": "company_code", "type": "string"}],
    "Dim_Padded": [{"name": "company_code", "type": "string"}],
}


def test_column_types_reads_the_typed_columns_only():
    raw = json.dumps({"A": [{"name": "X", "type": "int"}, {"name": "y"}], "B": ["z"]})
    assert column_types(raw) == {"A": {"x": "int"}}
    assert column_types("not json") == {}


def test_a_number_key_joined_to_a_text_key_is_reported():
    found = join_key_type_warnings({"Fact_Sales": YAML}, JKM, column_types(TYPES), {})
    assert [(f["view"], f["join"]) for f in found] == [("Fact_Sales", "dim_company")]
    assert "bigint" in found[0]["reason"] and "string" in found[0]["reason"]


def test_keys_of_one_kind_are_not_reported():
    same = {**TYPES, "Fact_Sales": [{"name": "company_code", "type": "string"}]}
    assert (
        join_key_type_warnings({"Fact_Sales": YAML}, JKM, column_types(same), {}) == []
    )


def test_without_types_a_power_query_key_conversion_is_reported():
    found = join_key_type_warnings(
        {"Fact_Sales": YAML},
        JKM,
        {},
        {"Fact_Sales": ["company_code -> type text: no exact SQL equivalent"]},
    )
    assert [f["join"] for f in found] == ["dim_company"]
    assert "Power Query converts source.company_code to type text" in found[0]["reason"]


def test_answer_notes_adds_a_warning_and_a_limitation():
    limitations: dict = {}
    pipeline = SimpleNamespace(
        config={"join_key_map": JKM},
        mquery_tables={},
        emitted_yaml={"Fact_Sales": YAML},
        _limitations=limitations,
    )
    notes = answer_notes(None, pipeline, json.dumps(TYPES))
    assert notes["reconciliation_skipped"] is None
    assert len(notes["warnings"]) == 1
    assert "Fact_Sales/dim_company" in notes["warnings"][0]
    assert limitations["join_key_type_mismatches"][0]["join"] == "dim_company"


def test_answer_notes_without_findings_is_the_reconciliation_note():
    pipeline = SimpleNamespace(config={}, mquery_tables={}, emitted_yaml={})
    assert answer_notes("no warehouse", pipeline, None) == {
        "reconciliation_skipped": "no warehouse",
        "warnings": ["no warehouse"],
    }
