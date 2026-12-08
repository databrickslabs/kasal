# Benchmark results

- Date: 2026-12-08
- Kasal commit: 08f8e05c2-dirty
- LLM endpoint: none (deterministic translation)
- Kind of run: live: deployed, checked and compared with reference SQL on the source tables, not with Power BI

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 7 | 2 | 7 | 566 | 566 | 7 | 77.8 % | 73.3 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Revenue YTD | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX function). Original DAX needs manual translation. |
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## What this result is

- **Compared with reference SQL on the source tables (`samples.tpch`), not with Power BI.** No Power BI model was built or read. The reference values are in `src/backend/tests/benchmark/models/example_sales/reference_sql.yml`.
- **Views:** `main.kasal_bench_live` (scratch schema, dropped after the run). The source tables there are `src_*` copies of the model's four tables, built from `samples.tpch` with `source_tables.sql`, renamed to avoid a name clash with the view names.
- **Translator:** deterministic rules only (`use_llm_fallback: false`); no LLM endpoint.
- **Cells:** per measure, the total and one group by `date_month` (the only dimension the views declare). Net Revenue PY is compared by month only.
- **Not compared:** Net Revenue YTD (not translated: TOTALYTD is not emitted) and Revenue vs Target % (cross-fact, in no view).
- **Commit:** `08f8e05c2-dirty`: the checkout had uncommitted changes (the reference comparison code and this result) when the run was made.
- **Evidence:** `evidence/reference_answer.json` (every cell's aggregate and the first differences), `evidence/metric_views/` (the generated YAML of the two views).
