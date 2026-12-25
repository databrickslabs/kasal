"""The LLM re-offers the declined readers of a selector wrapper placed in the same view once.

Names are invented: the wrapper ``Revenue Pick`` (a numeric selector ``Pick_Num[Index]``) and its
reader ``Revenue Share`` (declined by the LLM, "needs the measure [Revenue Pick]"), plus an
unrelated declined measure ``Margin Note``. The LLM is a fake.
"""

from types import SimpleNamespace

from src.services.tools.metric_view_utils import slicer_reoffer
from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.dax_translator import DaxTranslator
from src.services.tools.metric_view_utils.selection_measures import (
    inherit_differences,
)
from src.services.tools.metric_view_utils.slicer_parameters import (
    SlicerReport,
    SlicerScope,
    connected_tables,
    plan_view,
)

RELATIONSHIPS = [{"from_table": "Orders", "to_table": "Customers"}]


def _row(name, dax, table="Orders"):
    return {
        "measure_name": name,
        "original_name": name,
        "dax_expression": dax,
        "proposed_allocation": table,
    }


def _declined(name, dax, reason):
    return TranslationResult(
        measure_name=name.lower().replace(" ", "_"),
        original_name=name,
        sql_expr=None,
        is_translatable=False,
        skip_reason=reason,
        dax_expression=dax,
        category="single_table",
        confidence="low",
    )


def _spec_after_process_table():
    """A view as process_table leaves it: the wrapper's rows were handed on rewritten, the
    LLM declined its readers while the wrapper was still unplaced."""
    rows = [
        _row("Revenue MTD", "SUM(Orders[Amount])"),
        _row("Revenue YTD", "SUM(Orders[Amount])"),
        _row(
            "Revenue Pick",
            "SWITCH(SELECTEDVALUE(Pick_Num[Index]), 1, [Revenue MTD], 2, [Revenue YTD])",
            table="Pick_Num",
        ),
    ]
    translator = DaxTranslator({})
    translator.set_model_relationships(RELATIONSHIPS)
    translator.set_fact_joins([])
    plan = plan_view(
        "Orders",
        rows,
        rows,
        SlicerScope(
            connected=connected_tables(RELATIONSHIPS),
            taken_names=set(),
            llm_enabled=True,
            trivial_only=False,
        ),
    )
    spec = MetricViewSpec(
        fact_table_key="Orders",
        source_table="cat.sch.orders",
        view_name="orders_view",
        comment="Orders",
        joins=[],
        dimensions=[],
        measures=[],
        untranslatable=[],
        fact_columns=["Amount", "Region"],
    )
    for row in plan.process_rows:
        if row["measure_name"] == "Revenue Pick":
            # Unplaced when the LLM saw the view: a gap, with the LLM's decline.
            spec.untranslatable.append(
                _declined(
                    "Revenue Pick",
                    row["dax_expression"],
                    "not translated by rules; LLM not enabled",
                )
            )
            continue
        result = translator.translate(row, "Orders")
        (spec.measures if result.is_translatable else spec.untranslatable).append(
            result
        )
    spec.untranslatable.append(
        _declined(
            "Revenue Share",
            # Text over a placed measure: not arithmetic, so only the LLM can take it.
            'FORMAT([Revenue Pick], "#,0") & " units"',
            "not translated by rules; LLM declined [composed]: needs the measure "
            "[Revenue Pick] to be defined first",
        )
    )
    spec.untranslatable.append(
        _declined(
            "Margin Note",
            "[Revenue MTD] * 0.1",
            "not translated by rules; LLM declined [display_layer]",
        )
    )
    return plan, spec


def _ctx(llm_on: bool):
    return SimpleNamespace(
        llm_config={"use_llm_fallback": llm_on, "llm_model": "fake-model"},
        llm_held=frozenset(),
        mquery_tables={},
        source_columns={},
        slicer_parameters=[],
    )


def _table_info():
    return TableInfo(
        table_name="Orders",
        source_table="cat.sch.orders",
        aggregate_columns=[{"name": "Amount", "source_col": "Amount"}],
        group_by_columns=[],
        calculated_columns=[],
        is_fact=True,
        full_sql="",
    )


def _patch_llm(monkeypatch, calls, translate_to=None):
    """A fake LLM: it translates each reader to ``translate_to`` (SQL) and records the call."""

    async def fake_translate(measures, **kwargs):
        calls.append({"names": [m.original_name for m in measures], **kwargs})
        for m in measures:
            if translate_to is not None:
                m.sql_expr = translate_to
                m.is_translatable = True
                m.skip_reason = ""
        return measures

    monkeypatch.setattr(slicer_reoffer, "translate_batch_with_llm", fake_translate)
    monkeypatch.setattr(slicer_reoffer, "_llm_context", lambda *a, **k: "table context")
    monkeypatch.setattr(
        slicer_reoffer, "known_names", lambda *a, **k: SimpleNamespace()
    )


def _settle(monkeypatch, *, llm_on=True, translate_to="SUM(source.Amount) * 0.5"):
    calls = []
    _patch_llm(monkeypatch, calls, translate_to)
    plan, spec = _spec_after_process_table()
    report = SlicerReport()
    slicer_reoffer.settle_selection(
        plan,
        spec,
        DaxTranslator({}),
        report,
        _ctx(llm_on),
        "Orders",
        _table_info(),
        resolve_var_chain_fn=lambda dax: dax,
        extract_divide_args_fn=lambda dax: None,
    )
    return spec, calls


def test_the_declined_reader_of_a_placed_wrapper_is_offered_once_and_translated(
    monkeypatch,
):
    spec, calls = _settle(monkeypatch)
    assert len(calls) == 1
    # Only the reader of the placed wrapper is offered; the unrelated declined note is not.
    assert calls[0]["names"] == ["Revenue Share"]
    assert calls[0]["_retry_round"] is False
    names = {m.original_name for m in spec.measures}
    assert "Revenue Share" in names
    assert "Revenue Share" not in {m.original_name for m in spec.untranslatable}
    assert "Margin Note" in {m.original_name for m in spec.untranslatable}


def test_the_translated_reader_inherits_the_wrappers_stated_difference(monkeypatch):
    spec, _ = _settle(monkeypatch)
    wrapper = next(m for m in spec.measures if m.original_name == "Revenue Pick")
    assert wrapper.stated_difference.startswith("selection:")
    # inherit_differences runs once per run after every view; the reader carries the difference.
    inherit_differences({"Orders": spec})
    reader = next(m for m in spec.measures if m.original_name == "Revenue Share")
    assert "through [Revenue Pick]" in reader.stated_difference


def test_no_offer_when_the_llm_fallback_is_off(monkeypatch):
    spec, calls = _settle(monkeypatch, llm_on=False)
    assert calls == []
    assert "Revenue Share" in {m.original_name for m in spec.untranslatable}


def test_no_offer_when_no_declined_reader_reads_a_placed_measure(monkeypatch):
    calls = []
    _patch_llm(monkeypatch, calls, "SUM(source.Amount)")
    plan, spec = _spec_after_process_table()
    spec.untranslatable[:] = [
        m for m in spec.untranslatable if m.original_name != "Revenue Share"
    ]
    slicer_reoffer.settle_selection(
        plan,
        spec,
        DaxTranslator({}),
        SlicerReport(),
        _ctx(True),
        "Orders",
        _table_info(),
        resolve_var_chain_fn=lambda dax: dax,
        extract_divide_args_fn=lambda dax: None,
    )
    assert calls == []


def test_a_failing_llm_leaves_the_view_as_it_was(monkeypatch):
    async def boom(measures, **kwargs):
        raise RuntimeError("endpoint down")

    monkeypatch.setattr(slicer_reoffer, "translate_batch_with_llm", boom)
    monkeypatch.setattr(slicer_reoffer, "_llm_context", lambda *a, **k: "")
    monkeypatch.setattr(
        slicer_reoffer, "known_names", lambda *a, **k: SimpleNamespace()
    )
    plan, spec = _spec_after_process_table()
    slicer_reoffer.settle_selection(
        plan,
        spec,
        DaxTranslator({}),
        SlicerReport(),
        _ctx(True),
        "Orders",
        _table_info(),
        resolve_var_chain_fn=lambda dax: dax,
        extract_divide_args_fn=lambda dax: None,
    )
    assert "Revenue Share" in {m.original_name for m in spec.untranslatable}
