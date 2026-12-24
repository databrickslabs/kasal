"""Review drafts (``review_drafts``): the SQL a guard refused is kept for a reviewer, never placed.

Made-up model: fact ``Orders`` (columns q, y, t, region). The LLM is a fake endpoint.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import re
from unittest.mock import patch

from src.services.tools.metric_view_utils import (
    dax_llm_endpoint,
    dax_llm_fallback,
    review_drafts,
)
from src.services.tools.metric_view_utils.dax_llm_approximation import settle
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TranslationResult,
)
from src.services.tools.metric_view_utils.llm_answer_checks import KnownNames
from src.services.tools.metric_view_utils.reconciliation.review_list import (
    REVIEW_FIELDS,
    build_review_list,
    review_csv,
)
from src.services.tools.metric_view_utils.report_emitter import emit_migration_report
from src.services.tools.metric_view_utils.yaml_emitter import emit_yaml

_COLUMNS = ("q", "y", "t", "region")
_PLAIN = "CALCULATE(SUMX(Orders, Orders[q]))"
#: A DAX-only function in the answer: the sanitizer refuses it ("DAX left in the SQL").
_LEAKED_SQL = "SUM(q) + ISFILTERED(region)"


def _m(name: str, dax: str = _PLAIN, reason: str = "") -> TranslationResult:
    return TranslationResult(
        measure_name=re.sub(r"\W+", "_", name.lower()).strip("_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason=reason,
        dax_expression=dax,
        confidence="",
        category="single_table",
    )


class _Endpoint:
    """Answers each measure by name from ``script`` (the last answer repeats)."""

    def __init__(self, script: dict[str, dict]):
        self.script = script

    async def __call__(self, prompt, system_prompt, model, max_tokens=2000):
        out = []
        for name in re.findall(r"^\d+\. name: (.+)$", prompt, re.MULTILINE):
            answer = dict(self.script[name])
            answer.setdefault("success", bool(answer.get("sql_expr")))
            out.append(
                {
                    "measure_name": name,
                    "dax_class": "unsupported",
                    "confidence": "high",
                    "explanation": "",
                    **answer,
                }
            )
        return {"content": json.dumps(out), "usage": {}}


def _run(measures: list[TranslationResult], script: dict[str, dict]):
    known = KnownNames(fact=_COLUMNS)
    patches = [
        patch.object(dax_llm_endpoint, "call_llm", _Endpoint(script)),
        patch.object(dax_llm_fallback, "_dax_llm_batch_size", lambda: 12),
    ]
    for p in patches:
        p.start()
    try:
        asyncio.run(
            dax_llm_fallback.translate_batch_with_llm(
                measures,
                "Orders",
                set(),
                {},
                view_columns=frozenset(_COLUMNS),
                known_names=known,
                measure_dax={m.original_name: m.dax_expression for m in measures},
            )
        )
    finally:
        for p in patches:
            p.stop()
    return {m.original_name: m for m in measures}


def _spec(untranslatable: list[TranslationResult]) -> MetricViewSpec:
    return MetricViewSpec(
        fact_table_key="Orders",
        source_table="cat.sch.orders",
        view_name="orders_uc_metric_view",
        comment="Made-up view",
        joins=[],
        dimensions=[{"name": "region", "expr": "source.region", "comment": "Region"}],
        measures=[
            TranslationResult(
                measure_name="alpha_total",
                original_name="Alpha Total",
                sql_expr="SUM(source.q)",
                is_translatable=True,
                skip_reason="",
                dax_expression="SUM(Orders[q])",
                confidence="high",
                category="base",
            )
        ],
        untranslatable=untranslatable,
    )


# -- capture -----------------------------------------------------------------------------------


def test_guard_refused_answer_keeps_a_draft_and_is_not_placed():
    beta = _m("Beta Leak")
    beta.dax_expression = _PLAIN
    out = _run(
        [beta],
        {
            "Beta Leak": {
                "success": True,
                "sql_expr": _LEAKED_SQL,
                "explanation": "sums q, filtered by region",
            }
        },
    )["Beta Leak"]
    assert out.is_translatable is False
    assert out.sql_expr is None
    assert out.skip_reason.startswith("LLM translation rejected: DAX left")
    assert out.review_draft == {
        "sql": _LEAKED_SQL,
        "note": "sums q, filtered by region",
        "objection": "DAX left in the SQL",
    }


def test_plain_decline_has_no_draft():
    gamma = _m("Gamma Decline")
    out = _run(
        [gamma],
        {
            "Gamma Decline": {
                "success": False,
                "error": "no exact form",
                "dax_class": "unsupported",
            }
        },
    )["Gamma Decline"]
    assert out.is_translatable is False
    assert out.review_draft is None


def test_approximation_without_the_difference_line_keeps_a_draft():
    delta = _m("Delta Close")
    apply_calls = []

    def apply(measure, answer, usage=None):
        apply_calls.append(answer)

    placed = settle(
        delta,
        {
            "success": True,
            "sql_expr": "SUM(q)",
            "approximation": "",
            "explanation": "x",
        },
        apply,
    )
    assert placed is False
    assert delta.review_draft == {
        "sql": "SUM(q)",
        "note": "x",
        "objection": "the answer does not state what differs from the DAX",
    }


def test_capture_without_sql_keeps_nothing_and_leaves_an_earlier_draft():
    m = _m("Epsilon")
    review_drafts.capture(m, "", "no sql")
    assert m.review_draft is None
    review_drafts.capture(m, "SUM(q)", "first")
    review_drafts.capture(m, "", "second")
    assert m.review_draft["objection"] == "first"


def test_discard_drops_the_draft():
    m = _m("Zeta")
    review_drafts.capture(m, "SUM(q)", "objection")
    review_drafts.discard(m)
    assert m.review_draft is None


# -- redaction and size ------------------------------------------------------------------------


def test_draft_text_is_redacted_before_it_is_kept():
    token = "dapi" + "0123456789abcdef" * 2
    m = _m("Eta")
    review_drafts.capture(m, f"SUM(q) -- {token}", f"key {token}", f"note {token}")
    assert token not in json.dumps(m.review_draft)
    assert "REDACTED" in m.review_draft["sql"]


def test_draft_text_is_capped_with_an_ellipsis():
    m = _m("Theta")
    review_drafts.capture(m, "x" * 3000, "objection")
    assert len(m.review_draft["sql"]) == review_drafts.DRAFT_CHARS
    assert m.review_draft["sql"].endswith("…")


# -- placement and counts ----------------------------------------------------------------------


def test_drafts_do_not_change_placed_measures_or_counts():
    good = _m("Iota Sum")
    good.dax_expression = "SUM(Orders[q])"
    refused = _m("Kappa Leak")
    out = _run(
        [good, refused],
        {
            "Iota Sum": {"success": True, "sql_expr": "SUM(q)", "explanation": "sum"},
            "Kappa Leak": {"success": True, "sql_expr": _LEAKED_SQL},
        },
    )
    assert out["Iota Sum"].is_translatable is True
    assert out["Iota Sum"].sql_expr == "SUM(q)"
    assert out["Iota Sum"].review_draft is None
    assert out["Kappa Leak"].is_translatable is False
    assert out["Kappa Leak"].review_draft is not None
    listed = review_drafts.listing({"orders": _spec([out["Kappa Leak"]])})
    assert listed["count"] == 1
    assert listed["measures"][0]["objection"] == "DAX left in the SQL"


def test_deployed_measures_are_byte_identical_with_and_without_drafts():
    plain = _spec([_m("Lambda Gap")])
    with_draft = _spec([_m("Lambda Gap")])
    review_drafts.capture(
        with_draft.untranslatable[0], "SUM(q) + ISFILTERED(region)", "x"
    )

    def measure_text(spec: MetricViewSpec) -> str:
        text = emit_yaml(spec)
        return "\n".join(
            line for line in text.splitlines() if not line.lstrip().startswith("#")
        )

    assert measure_text(plain) == measure_text(with_draft)
    assert "Draft SQL" not in emit_yaml(plain)
    assert "Draft SQL" in emit_yaml(with_draft)
    assert len(plain.measures) == len(with_draft.measures)
    assert len(plain.untranslatable) == len(with_draft.untranslatable)


# -- what a reviewer sees ----------------------------------------------------------------------


def test_yaml_comment_block_shows_the_draft_under_the_dax():
    refused = _m("Mu Gap")
    refused.dax_expression = _PLAIN
    review_drafts.capture(refused, _LEAKED_SQL, "DAX left in the SQL")
    text = emit_yaml(_spec([refused]))
    lines = text.splitlines()
    sql_at = lines.index(
        f"  #       Draft SQL (not deployed, needs review): {_LEAKED_SQL}"
    )
    assert lines[sql_at + 1] == "  #       Not placed because: DAX left in the SQL"
    assert lines[sql_at - 1].startswith("  #         ")  # under the DAX lines


def test_review_csv_has_the_draft_columns_and_the_draft_cells():
    assert "draft_sql" in REVIEW_FIELDS and "draft_objection" in REVIEW_FIELDS
    output = {
        "untranslatable_items": [
            {
                "table_key": "Orders",
                "view_name": "orders_uc_metric_view",
                "original_name": "Nu Leak",
                "skip_reason": "LLM translation rejected: DAX left in the SQL",
                "dax_expression": _PLAIN,
                "review_draft": {
                    "sql": _LEAKED_SQL,
                    "objection": "DAX left in the SQL",
                },
            }
        ]
    }
    rows = build_review_list(output)
    row = next(r for r in rows if r["measure"] == "Nu Leak")
    assert row["draft_sql"] == _LEAKED_SQL
    assert row["draft_objection"] == "DAX left in the SQL"
    parsed = list(csv.DictReader(io.StringIO(review_csv(rows))))
    assert parsed[0]["draft_sql"] == _LEAKED_SQL
    assert parsed[0]["draft_objection"] == "DAX left in the SQL"


def test_report_has_a_review_drafts_section_with_the_count():
    refused = _m("Xi Gap")
    review_drafts.capture(refused, _LEAKED_SQL, "DAX left in the SQL")
    report = emit_migration_report(
        {"Orders": _spec([refused])}, stats={}, config={}, limitations={}
    )
    assert "## Review drafts" in report
    assert "1 measure(s) carry a review draft" in report
    assert "review.csv" in report
