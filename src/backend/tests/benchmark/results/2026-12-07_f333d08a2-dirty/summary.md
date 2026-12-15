# Benchmark results

- Date: 2026-12-07
- Kasal commit: f333d08a2-dirty
- LLM endpoint: none (deterministic translation)
- Kind of run: offline, deterministic translation only, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 7 | 2 | n/a | n/a | n/a | n/a | n/a | 0.61 s |
| synthetic_retail | 34 | 17 | 17 | n/a | n/a | n/a | n/a | n/a | 0.03 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Revenue YTD | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX function). Original DAX needs manual translation. |
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales per Customer | arithmetic | No matching pattern |
| Discounted Sales | iterator | No matching pattern |
| Bike Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Large Order Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales All Channels | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Share of All Products | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales YTD | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX function). Original DAX needs manual translation. |
| Sales Previous Month | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales Rolling 3 Months | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Margin Band | switch | No matching pattern |
| Selected Metric | switch | SELECTEDVALUE+SWITCH (parameterized) |
| Channel Weighted Sales | switch | No matching pattern |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | No matching pattern |
