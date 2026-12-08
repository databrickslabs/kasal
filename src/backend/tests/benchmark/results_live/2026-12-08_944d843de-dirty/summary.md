# Benchmark results

- Date: 2026-12-08
- Kasal commit: 944d843de-dirty
- LLM endpoint: none (deterministic translation)
- Kind of run: live: deployed, checked and compared with reference SQL on the source tables, not with Power BI

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 1 | 8 | 634 | 634 | 8 | 88.9 % | 74.1 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |
