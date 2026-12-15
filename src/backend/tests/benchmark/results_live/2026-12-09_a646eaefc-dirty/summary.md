# Benchmark results

- Date: 2026-12-09
- Kasal commit: a646eaefc-dirty
- LLM endpoint: none (deterministic translation)
- Kind of run: live: deployed, checked and compared with Power BI

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | 8 | 88.9 % | 9 | 8 | 8 | 8 | 88.9 % | 646 | 634 | 74.1 s | 6 | 2 | 6 | 2 |

## example_sales: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 3 | 3 | 3 |
| arithmetic | yes | 3 | 3 | 3 |
| cross_fact | yes | 1 | 0 | 0 |
| time_intelligence | yes | 2 | 2 | 2 |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |
