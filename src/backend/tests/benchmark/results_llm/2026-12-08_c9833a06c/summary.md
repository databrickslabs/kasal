# Benchmark results

- Date: 2026-12-08
- Kasal commit: c9833a06c
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 1 | n/a | n/a | n/a | n/a | n/a | 14.1 s |
| regional_sales_sample | 15 | 6 | 9 | n/a | n/a | n/a | n/a | n/a | 41.6 s |
| sales_returns_sample | 58 | 18 | 40 | n/a | n/a | n/a | n/a | n/a | 84.8 s |
| synthetic_retail | 34 | 24 | 10 | n/a | n/a | n/a | n/a | n/a | 40.9 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## regional_sales_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue In Pipeline | iterator | LLM declined [display_layer] — display/formatting only — not a data measure; References [Forecast Adjustment Value] which is a display-layer slicer parameter, not a translatable measure |
| Forecast % | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; Depends on [Revenue In Pipeline] and [Rev Goal], both unavailable or display-layer |
| Forecast | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; Depends on [Revenue In Pipeline] which is display_layer (slicer-adjusted) |
| Revenue Open | iterator | LLM declined [display_layer] — display/formatting only — not a data measure; References [Forecast Adjustment Value] which is a display-layer slicer parameter, not a translatable measure |
| Rev Goal | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References table 'Opportunities' which is not the source table or a declared join. Metric views are single-sou |
| Forecast Adjustment Value | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE on a disconnected parameter table is display-layer logic, not a metric definition |
| Revenue Won Average Deal Size | iterator | LLM translation rejected: aggregate inside an aggregate |
| Forecast by Win/Loss Ratio | arithmetic | LLM declined [display_layer] — display/formatting only — not a data measure; Depends on [Revenue Open] which is display_layer (slicer-adjusted) |
| Fcst adj slicer alt text | display | LLM declined [display_layer] — display/formatting only — not a data measure; Text concatenation for slicer label is display-layer logic, not a metric definition |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with hierarchy-dependent ALL() scopes is not translatable — requires source-view ROW_NUMBER() precompute per hierarchy level |
| Product Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX) — requires source-view rank precompute as a dimension before this measure can be translated |
| Product Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX) — requires source-view rank precompute as a dimension before this measure can be translated |
| Store Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable — requires source-view ROW_NUMBER() precompute |
| Store Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Store Top N] (RANKX) — requires source-view rank precompute as a dimension before this measure can be translated |
| Store Sales Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [Store Top N] ranking measure which requires source-view ROW_NUMBER() precompute |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with hierarchy-dependent ALL() scopes is not translatable — requires source-view ROW_NUMBER() precompute per hierarchy level |
| Product Returns Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [ProductR Top N] ranking measure which requires source-view ROW_NUMBER() precompute |
| Product Returns Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [ProductR Top N] ranking measure which requires source-view ROW_NUMBER() precompute |
| StoreR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable — requires source-view ROW_NUMBER() precompute |
| Store Returns Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [StoreR Top N] ranking measure which requires source-view ROW_NUMBER() precompute |
| Returns Sales Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [StoreR Top N] ranking measure which requires source-view ROW_NUMBER() precompute |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE on a disconnected parameter table is display-layer logic — not a metric definition |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Average depends on a chain of unavailable measures |
| WIF Units Returned Average | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Difference depends on unavailable measures |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measures: WIF Units Returned_1 and WIF Units Returned_2 are not available in the MEASURE() reference list |
| WIF Units Returned_1 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALLSELECTED has no exact metric view equivalent — approximation with range: all window flattens slicer-scope s |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on untranslatable [WIF Adjusted Units Returned] and uses ALLSELECTED(Calendar[Date]) (time-intelligenc |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References '% Return Rate'[% Return Rate Value] from a disconnected parameter table (not source or declared jo |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References '% Return Rate'[% Return Rate Value] from disconnected parameter table |
| WIF Profit | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on untranslatable measures [WIF Same] and [WIF Adjusted Net Sales] |
| Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Adjusted Sales is not available in the MEASURE() reference list |
| WIF Adjusted Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Units Returned_1] which is not in the available measures list |
| WIF Sales | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALL on a hierarchy level (Date.Month) is a coarser-LOD over multiple date grains — approximation with range: a |
| WIF Same | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on parameter-table scalar [% Return Rate Value] and coarser-LOD CALCULATE with ALL(Store) |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the MEASURE() reference list |
| WIF Total Forecast | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (which depends on WIF Profit) is not available in the MEASURE() reference list |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the MEASURE() reference list |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (which depends on WIF Profit) is not available in the MEASURE() reference list |
| Profit Indicator | display | FORMAT function (display-only) |
| Total Return Rate | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence directive: NOT validated this run. ALL(Calendar[Date].[Month]) removes time-dimension filter |
| Association | display | LLM declined [unsupported] — no UC metric-view equivalent; Measure produces a text string via CONCATENATE, then attempts invalid text-to-number conversion with VALUE(). This is display-layer logic wit |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; String literal for tooltip — display-layer only, not a metric definition |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; String literal for tooltip — display-layer only, not a metric definition |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales All Channels | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires window measure with range: all over channel dimension (coarser LOD). Source view must declare channel |
| Share of All Products | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires window measure with range: all over product dimension (share-of-total pattern). Must define sales_all |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence (trailing 3-month window) not validated this run per directive. Requires window measure with |
| Margin Band | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer conditional formatting (text labels based on measure thresholds). Not a metric view measure; handle in dashbo |
| Selected Metric | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer slicer dispatch (SWITCH/SELECTEDVALUE). Define each option as a separate measure; let the dashboard handle th |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer conditional formatting (color codes). Not a metric view measure; handle in dashboard/visual layer |
