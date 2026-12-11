# Benchmark results

- Date: 2026-12-07
- Kasal commit: f333d08a2-dirty
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 7 | 2 | n/a | n/a | n/a | n/a | n/a | 19.1 s |
| synthetic_retail | 34 | 22 | 12 | n/a | n/a | n/a | n/a | n/a | 44.6 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Revenue YTD | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence function TOTALYTD declined per directive: NOT validated this run. Requires validation of fis |
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales All Channels | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires window measure with range: all over channel dimension for share-of-total pattern |
| Share of All Products | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires window measure with range: all over product dimension for share-of-total pattern |
| Sales YTD | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run - requires window measure for YTD cumulative aggregation |
| Sales Previous Month | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run - requires LAG window or calendar self-join for prior-month offset |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run - requires window measure with trailing 3 month range |
| Margin Band | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer conditional formatting on aggregated measure - handle in dashboard or requires dynamic segmentation with sour |
| Selected Metric | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer slicer dispatch - define each metric separately and handle selection in dashboard |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer logic (conditional color formatting) has no metric view equivalent. Use the underlying measure 'gross_margin_ |
