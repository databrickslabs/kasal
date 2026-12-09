# Benchmark results

- Date: 2026-12-09
- Kasal commit: 0ed39dfdd
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | n/a | n/a | 9 | 8 | n/a | n/a | n/a | n/a | n/a | 13.5 s | 6 | 2 | 6 | 2 |
| regional_sales_sample | 13 | 6 | 46.2 % | n/a | n/a | 15 | 7 | n/a | n/a | n/a | n/a | n/a | 36.8 s | 7 | 0 | 6 | 0 |
| sales_returns_sample | 47 | 20 | 42.6 % | n/a | n/a | 58 | 20 | n/a | n/a | n/a | n/a | n/a | 78.3 s | 16 | 4 | 16 | 4 |
| synthetic_retail | 30 | 25 | 83.3 % | n/a | n/a | 34 | 25 | n/a | n/a | n/a | n/a | n/a | 37.2 s | 22 | 3 | 22 | 3 |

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
| arithmetic | yes | 5 | 1 | n/a |
| calculate_filter | yes | 3 | 3 | n/a |
| iterator | yes | 4 | 1 | n/a |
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
| Revenue In Pipeline | iterator | LLM translation rejected: a what-if parameter's value was computed into a constant |
| Forecast % | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; References undefined measure [Rev Goal] not in available MEASURE() list |
| Forecast | arithmetic | depends on [Revenue In Pipeline], which is not translated |
| Revenue Open | iterator | LLM translation rejected: a what-if parameter's value was computed into a constant |
| Rev Goal | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Measure references table 'Opportunities' which is not the source table and not a declared join. Architecture c |
| Revenue Won Average Deal Size | iterator | LLM translation rejected: aggregate inside an aggregate |
| Forecast by Win/Loss Ratio | arithmetic | depends on [Revenue Open], which is not translated |
| Fcst adj slicer alt text | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer text concatenation for UI labels, not a metric definition |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not expressible as a metric view measure. Requires source-view precompute of rank per hierarchy le |
| Product Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on 'Product Top N' (RANKX), which is unsupported. Requires source-view precompute of rank column |
| Product Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on 'Product Top N' (RANKX), which is unsupported. Requires source-view precompute of rank column |
| Store Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not expressible as a metric view measure. Requires source-view precompute using ROW_NUMBER() OVER or dashboard-layer ranking |
| Store Sales Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on 'Store Top N' (RANKX), which is unsupported. Requires source-view precompute of rank column |
| Store Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on 'Store Top N' (RANKX), which is unsupported. Requires source-view precompute of rank column |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX with ISINSCOPE hierarchy dispatch is not expressible as a metric view measure. Requires source-view precompute of rank per hierarchy le |
| Product Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] rank measure which requires source-view precompute (ROW_NUMBER() OVER ...). RANKX is not a metric view aggregate |
| Product Returns Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [ProductR Top N] rank measure which requires source-view precompute (ROW_NUMBER() OVER ...). RANKX is not a metric view aggregate |
| StoreR Top N | rank | LLM declined [unsupported] — no UC metric-view equivalent; RANKX is not expressible as a metric view measure. Requires source-view precompute using ROW_NUMBER() OVER or dashboard-layer ranking |
| Store Returns Other | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] rank measure which requires source-view precompute (ROW_NUMBER() OVER ...). RANKX is not a metric view aggregate |
| Returns Sales Top 3 | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Depends on [StoreR Top N] rank measure which requires source-view precompute (ROW_NUMBER() OVER ...). RANKX is not a metric view aggregate |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE of what-if parameter % Return Rate[% Return Rate]: no value. Set the what_if_values option, e.g. {"% Return Rate": <number>} |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Units Returned Average is not available (it depends on a chain of unavailable measures) |
| WIF Units Returned Average | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Units Returned Difference is not available (it depends on WIF Units Returned_1 and WIF Units Returned_2) |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measures WIF Units Returned_1 and WIF Units Returned_2 are not available in the translation context |
| WIF Units Returned_1 | what_if | LLM translation rejected: filter-context removal dropped — the DAX ignores a filter (ALL / REMOVEFILTERS) and the SQL is the measure with that filter still applied |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Adjusted Units Returned] (measure 6) which is not translatable due to parameter-table dependen |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on '% Return Rate'[% Return Rate Value] from a disconnected parameter table. Parameter tables are not  |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on '% Return Rate'[% Return Rate Value] from a disconnected parameter table. Parameter tables are not  |
| WIF Profit | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Same] and [WIF Adjusted Net Sales] which are not translatable due to parameter-table dependenc |
| Profit Difference | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Adjusted Sales] (measure 9) which is not translatable due to parameter-table dependency. Canno |
| WIF Adjusted Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); References [WIF Units Returned_1] which is not in the available translated measures list and likely depends on |
| WIF Same | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [% Return Rate Value] from a disconnected parameter table. Parameter tables are not expressible in  |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Profit is not available in the translation context |
| WIF Total Forecast | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Forecast is not available (it depends on WIF Profit) |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Profit is not available in the translation context |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Dependent measure WIF Forecast is not available (it depends on WIF Profit) |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer string concatenation — not a numeric measure definition |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string for display (tooltip image URL). Not a metric definition — skip |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string for display (tooltip image URL). Not a metric definition — skip |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Share of All Products | context_removal | LLM translation rejected: SQL uses MEASURE() of a measure the DAX does not reference: sales_amount_all_products |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run; requires window measure with trailing 3 month range over calendar da |
| Margin Band | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer conditional label based on aggregated measure; not an aggregatable metric definition |
| Selected Metric | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; Slicer-driven measure selection; define each option as a separate measure and let the dashboard handle the toggle |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer color formatting based on measure value; not a metric definition |
