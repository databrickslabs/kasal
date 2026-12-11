# Benchmark results

- Date: 2026-12-07
- Kasal commit: 667a70a1d
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 6 | 3 | n/a | n/a | n/a | n/a | n/a | 13.2 s |
| synthetic_retail | 34 | 14 | 20 | n/a | n/a | n/a | n/a | n/a | 30.5 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Revenue YTD | time_intelligence | not written to the view: a column, join or dimension it reads is not in the view |
| Net Revenue PY | time_intelligence | prior year: the view has no period a window can order by (a fiscper / calmonth column, or the measure's calendar joined) |
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Online Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Store Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Online Sales % | calculate_filter | not written to the view: a column, join or dimension it reads is not in the view |
| Bike Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Large Order Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales All Channels | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Share of All Products | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales YTD | time_intelligence | not written to the view: a column, join or dimension it reads is not in the view |
| Sales PY | time_intelligence | prior year: the view has no period a window can order by (a fiscper / calmonth column, or the measure's calendar joined) |
| Sales YoY % | time_intelligence | uses a prior-year measure that is not in this view (the view has no period a window can order by) |
| Sales Previous Month | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales Rolling 3 Months | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Margin Band | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Post-aggregation banding of a measure into string labels (High/Medium/Low) is display-layer logic. Use the gross_margin_pct |
| Selected Metric | switch | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE slicer dispatch pattern - not a metric view measure. Define each option (Sales Amount, Gross Margin, Units So |
| Channel Weighted Sales | switch | not written to the view: a column, join or dimension it reads is not in the view |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | not written to the view: a column, join or dimension it reads is not in the view |
