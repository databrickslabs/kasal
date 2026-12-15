# Benchmark results

- Date: 2026-12-11
- Kasal commit: 620404ec4
- LLM endpoint: none (deterministic translation)
- Kind of run: live: deployed, checked and compared with Power BI

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference | Approximated | Business approximated | Approximated at or above 90 % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 9 | 100 % | 9 | 100 % | 9 | 9 | 9 | 9 | 100 % | 727 | 727 | 87.4 s | 6 | 3 | 6 | 3 | 0 | 0 | 0 |

## example_sales: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 3 | 3 | 3 |
| arithmetic | yes | 3 | 3 | 3 |
| cross_fact | yes | 1 | 1 | 1 |
| time_intelligence | yes | 2 | 2 | 2 |
