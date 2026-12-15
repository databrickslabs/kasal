# Benchmark results

- Date: 2026-12-09
- Kasal commit: 447405435
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | n/a | n/a | 9 | 8 | n/a | n/a | n/a | n/a | n/a | 14.2 s | 6 | 2 | 6 | 2 |
| regional_sales_sample | 13 | 10 | 76.9 % | n/a | n/a | 15 | 11 | n/a | n/a | n/a | n/a | n/a | 39.8 s | 11 | 0 | 10 | 0 |
| sales_returns_sample | 47 | 20 | 42.6 % | n/a | n/a | 58 | 20 | n/a | n/a | n/a | n/a | n/a | 77.1 s | 16 | 4 | 16 | 4 |
| synthetic_retail | 30 | 25 | 83.3 % | n/a | n/a | 34 | 25 | n/a | n/a | n/a | n/a | n/a | 44.1 s | 22 | 3 | 22 | 3 |

## example_sales: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 3 | 3 | n/a |
| arithmetic | yes | 3 | 3 | n/a |
| cross_fact | yes | 1 | 0 | n/a |
| time_intelligence | yes | 2 | 2 | n/a |

## regional_sales_sample: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 1 | 1 | n/a |
| arithmetic | yes | 5 | 3 | n/a |
| calculate_filter | yes | 3 | 3 | n/a |
| iterator | yes | 4 | 3 | n/a |
| display | no | 1 | 0 | n/a |
| selected_value | no | 1 | 1 | n/a |

## sales_returns_sample: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| arithmetic | yes | 20 | 10 | n/a |
| calculate_filter | yes | 4 | 4 | n/a |
| context_removal | yes | 4 | 2 | n/a |
| rank | yes | 4 | 0 | n/a |
| time_intelligence | yes | 4 | 4 | n/a |
| what_if | yes | 11 | 0 | n/a |
| display | no | 10 | 0 | n/a |
| selected_value | no | 1 | 0 | n/a |

## synthetic_retail: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 8 | 8 | n/a |
| arithmetic | yes | 4 | 4 | n/a |
| calculate_filter | yes | 6 | 6 | n/a |
| context_removal | yes | 2 | 1 | n/a |
| cross_fact | yes | 2 | 0 | n/a |
| iterator | yes | 1 | 1 | n/a |
| renamed_column | yes | 1 | 0 | n/a |
| switch | yes | 1 | 1 | n/a |
| time_intelligence | yes | 5 | 4 | n/a |
| display | no | 3 | 0 | n/a |
| selected_value | no | 1 | 0 | n/a |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## regional_sales_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Forecast % | arithmetic | depends on [rev_goal], which is not translated |
| Rev Goal | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Measure references table 'Opportunities' which is not the source or a declared join, and references undefined  |
| Revenue Won Average Deal Size | iterator | LLM translation rejected: aggregate inside an aggregate |
| Fcst adj slicer alt text | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer string concatenation for slicer label. Not a metric definition |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not translatable — requires source-view ROW_NUMBER() precompute per hierarchy level or dashboard-l |
| Product Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX) — requires source-view rank precompute |
| Product Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX) — requires source-view rank precompute |
| Store Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable — requires source-view ROW_NUMBER() OVER precompute or dashboard-layer ranking |
| Store Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Store Top N] (RANKX) — requires source-view rank precompute |
| Store Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Store Top N] (RANKX) — requires source-view rank precompute |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not translatable — requires source-view ROW_NUMBER() precompute per hierarchy level or dashboard-l |
| Product Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] rank measure which is not translatable as a metric view measure (RANKX/ranking logic) |
| Product Returns Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] rank measure which is not translatable as a metric view measure (RANKX/ranking logic) |
| StoreR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable — requires source-view ROW_NUMBER() OVER precompute or dashboard-layer ranking |
| Store Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] rank measure which is not translatable as a metric view measure (RANKX/ranking logic) |
| Returns Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] rank measure which is not translatable as a metric view measure (RANKX/ranking logic) |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE of what-if parameter % Return Rate[% Return Rate]: no value. Set the what_if_values option, e.g. {"% Return Rate": <number>} |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Units Returned Average is not available (it depends on WIF Units Returned Difference, which depends on WIF Units Return |
| WIF Units Returned Average | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Units Returned Difference is not available (it depends on WIF Units Returned_1 and WIF Units Returned_2) |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measures WIF Units Returned_1 and WIF Units Returned_2 are not available in the translation context |
| WIF Units Returned_1 | what_if | LLM translation rejected: filter-context removal dropped — the DAX ignores a filter (ALL / REMOVEFILTERS) and the SQL is the measure with that filter still applied |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Adjusted Units Returned] which references a disconnected parameter table; ALLSELECTED approxim |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on '% Return Rate'[% Return Rate Value] from a disconnected parameter table (not source or a declared  |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [% Return Rate Value] from a disconnected parameter table (not source or a declared join); requires |
| WIF Profit | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Same] and [WIF Adjusted Net Sales] which reference a disconnected parameter table; requires ar |
| Profit Difference | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Adjusted Sales] which references measures not available and ultimately a disconnected paramete |
| WIF Adjusted Sales | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [WIF Units Returned_1] which is not available in the MEASURE() reference list |
| WIF Same | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [% Return Rate Value] from a disconnected parameter table (not source or a declared join); requires |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Profit is not available in the translation context |
| WIF Total Forecast | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Forecast is not available (it depends on WIF Profit) |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Profit is not available in the translation context |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Forecast is not available (it depends on WIF Profit) |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | LLM declined [display_layer] — display/formatting only — not a data measure; Measure concatenates text with a numeric aggregate and converts back to number — this is display-layer string manipulation  |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string constant — display-layer only, not a metric |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string constant — display-layer only, not a metric |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Share of All Products | context_removal | LLM translation rejected: SQL uses MEASURE() of a measure the DAX does not reference: sales_amount_all_products |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run—DATESINPERIOD requires a window measure with trailing 3 month range,  |
| Margin Band | display | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Dynamic segmentation on aggregated measure—requires source-view precompute of gross_margin_pct at the entity g |
| Selected Metric | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; Slicer-driven measure dispatch (SWITCH/SELECTEDVALUE)—not a metric view measure. Define each option as a separate measure a |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer conditional formatting (colour codes)—not a metric definition. Use the gross_margin_pct measure and apply col |
