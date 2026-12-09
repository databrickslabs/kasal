# Benchmark results

- Date: 2026-12-09
- Kasal commit: e8edb21f8
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | n/a | n/a | 9 | 8 | n/a | n/a | n/a | n/a | n/a | 15.4 s | 6 | 2 | 6 | 2 |
| regional_sales_sample | 13 | 10 | 76.9 % | n/a | n/a | 15 | 11 | n/a | n/a | n/a | n/a | n/a | 36.9 s | 11 | 0 | 10 | 0 |
| sales_returns_sample | 47 | 20 | 42.6 % | n/a | n/a | 58 | 20 | n/a | n/a | n/a | n/a | n/a | 75 s | 16 | 4 | 16 | 4 |
| synthetic_retail | 30 | 25 | 83.3 % | n/a | n/a | 34 | 25 | n/a | n/a | n/a | n/a | n/a | 43.3 s | 22 | 3 | 22 | 3 |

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
| Forecast % | arithmetic | not written to the view: a column, join or dimension it reads is not in the view |
| Rev Goal | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Cross-table reference to 'Opportunities' table not available in source or joins; requires architecture change  |
| Revenue Won Average Deal Size | iterator | LLM translation rejected: aggregate inside an aggregate |
| Fcst adj slicer alt text | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer string concatenation for slicer label; not a numeric measure definition |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not translatable without source-view precompute of per-level ranks |
| Product Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX), which is not translatable without source-view precompute of product rank |
| Product Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Product Top N] (RANKX), which is not translatable without source-view precompute of product rank |
| Store Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable without source-view precompute of store rank |
| Store Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Store Top N] (RANKX), which is not translatable without source-view precompute of store rank |
| Store Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [Store Top N] measure which is not available. TOPN/ranking patterns require source-view precompute or dashboard-layer logic |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not translatable without source-view precompute of per-level ranks |
| Product Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] measure which is not available. TOPN/ranking patterns require source-view precompute |
| Product Returns Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] measure which is not available. TOPN/ranking patterns require source-view precompute |
| StoreR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not translatable without source-view precompute of store rank by returns |
| Store Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] measure which is not available. TOPN/ranking patterns require source-view precompute |
| Returns Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] measure which is not available. TOPN/ranking patterns require source-view precompute |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE of what-if parameter % Return Rate[% Return Rate]: no value. Set the what_if_values option, e.g. {"% Return Rate": <number>} |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Average (and its dependencies) are not available |
| WIF Units Returned Average | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Difference (and its dependencies) are not available |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measures: WIF Units Returned_1 and WIF Units Returned_2 are not available in the translated measures list |
| WIF Units Returned_1 | what_if | LLM translation rejected: filter-context removal dropped — the DAX ignores a filter (ALL / REMOVEFILTERS) and the SQL is the measure with that filter still applied |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Adjusted Units Returned] which requires a parameter table value. Also uses ALLSELECTED which i |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References '% Return Rate'[% Return Rate Value] from a parameter/slicer table that is not part of the source o |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References '% Return Rate'[% Return Rate Value] from a parameter table that is not part of the source or decla |
| WIF Profit | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Same] and [WIF Adjusted Net Sales] which both require parameter table values. Requires source- |
| Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Adjusted Sales is not available in the translated measures list |
| WIF Adjusted Sales | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [WIF Units Returned_1] measure which is not available |
| WIF Same | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [% Return Rate Value] which is not available and appears to be from a parameter table. Requires sou |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the translated measures list |
| WIF Total Forecast | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (and its dependency WIF Profit) are not available |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the translated measures list |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (and its dependency WIF Profit) are not available |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | LLM declined [unsupported] — no UC metric-view equivalent; Referenced measure [Product Top N] is not available in the translation context, and the concatenate-then-parse-as-number pattern is not a sta |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string constant for display (tooltip) — not a metric definition |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string constant for display (tooltip) — not a metric definition |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Share of All Products | context_removal | LLM translation rejected: filter-context removal dropped — the DAX ignores a filter (ALL / REMOVEFILTERS) and the SQL is the measure with that filter still applied |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence (rolling window) not validated this run per directive—requires window measure with trailing  |
| Margin Band | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer bucketing of an aggregated measure into text labels—not a metric definition. Implement in the dashboard/visua |
| Selected Metric | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; Slicer-driven measure dispatch (SWITCH/SELECTEDVALUE)—not a metric definition. Define sales_amount, gross_margin, units_sol |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Conditional formatting (colour assignment based on measure value)—display-layer logic, not a metric definition. Implement i |
