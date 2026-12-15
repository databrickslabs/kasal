# Benchmark results

- Date: 2026-12-09
- Kasal commit: 936c49fc9
- LLM endpoint: none (deterministic translation)
- Kind of run: offline, deterministic translation only, not reconciled

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | n/a | n/a | 9 | 8 | n/a | n/a | n/a | n/a | n/a | 0.62 s | 6 | 2 | 6 | 2 |
| regional_sales_sample | 13 | 6 | 46.2 % | n/a | n/a | 15 | 7 | n/a | n/a | n/a | n/a | n/a | 0.02 s | 7 | 0 | 6 | 0 |
| sales_returns_sample | 47 | 20 | 42.6 % | n/a | n/a | 58 | 20 | n/a | n/a | n/a | n/a | n/a | 0.04 s | 16 | 4 | 16 | 4 |
| synthetic_retail | 30 | 21 | 70 % | n/a | n/a | 34 | 21 | n/a | n/a | n/a | n/a | n/a | 0.04 s | 18 | 3 | 18 | 3 |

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
| arithmetic | yes | 4 | 3 | n/a |
| calculate_filter | yes | 6 | 4 | n/a |
| context_removal | yes | 2 | 1 | n/a |
| cross_fact | yes | 2 | 0 | n/a |
| iterator | yes | 1 | 1 | n/a |
| renamed_column | yes | 1 | 0 | n/a |
| switch | yes | 1 | 0 | n/a |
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
| Revenue In Pipeline | iterator | No matching pattern |
| Forecast % | arithmetic | depends on [Revenue In Pipeline], which is not translated |
| Forecast | arithmetic | depends on [Revenue In Pipeline], which is not translated |
| Revenue Open | iterator | No matching pattern |
| Rev Goal | arithmetic | No matching pattern |
| Revenue Won Average Deal Size | iterator | a row iterator over a measure (AVERAGEX / SUMX of [Measure]): a view aggregate cannot iterate a measure |
| Forecast by Win/Loss Ratio | arithmetic | depends on [Revenue Open], which is not translated |
| Fcst adj slicer alt text | display | a conditional text result (display only, not a number) |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | RANKX over a dimension: a metric view ranks the rows of a query, not the members, so no view form; set static_ranks to rank the members in the source over all data |
| Product Sales Top 3 | arithmetic | depends on [Product Top N], which is not translated |
| Product Sales Other | arithmetic | depends on [Product Top N], which is not translated |
| Store Top N | rank | RANKX over a dimension: a metric view ranks the rows of a query, not the members, so no view form; set static_ranks to rank the members in the source over all data |
| Store Sales Other | arithmetic | depends on [Store Top N], which is not translated |
| Store Sales Top 3 | arithmetic | depends on [Store Top N], which is not translated |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | RANKX over a dimension: a metric view ranks the rows of a query, not the members, so no view form; set static_ranks to rank the members in the source over all data |
| Product Returns Other | arithmetic | depends on [ProductR Top N], which is not translated |
| Product Returns Top 3 | arithmetic | depends on [ProductR Top N], which is not translated |
| StoreR Top N | rank | RANKX over a dimension: a metric view ranks the rows of a query, not the members, so no view form; set static_ranks to rank the members in the source over all data |
| Store Returns Other | arithmetic | depends on [StoreR Top N], which is not translated |
| Returns Sales Top 3 | arithmetic | depends on [StoreR Top N], which is not translated |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE of what-if parameter % Return Rate[% Return Rate]: no value. Set the what_if_values option, e.g. {"% Return Rate": <number>} |
| WIF Units Returned | what_if | depends on [WIF Units Returned Average], which is not translated |
| WIF Units Returned Average | what_if | depends on [WIF Units Returned Difference], which is not translated |
| WIF Units Returned Difference | what_if | depends on [WIF Units Returned_1], which is not translated |
| WIF Units Returned_1 | what_if | ALLSELECTED('Calendar'[Date]): keeps the report's selections, which range: all drops too; no window of the view expresses it (not translated) |
| WIF Units Returned_2 | what_if | ALLSELECTED('Calendar'[Date]): keeps the report's selections, which range: all drops too; no window of the view expresses it (not translated) |
| WIF Adjusted Units Returned | what_if | depends on [% Return Rate Value], which is not translated |
| WIF Adjusted Net Sales | what_if | depends on [% Return Rate Value], which is not translated |
| WIF Profit | what_if | depends on [WIF Same], which is not translated |
| Profit Difference | arithmetic | depends on [WIF Adjusted Sales], which is not translated |
| WIF Adjusted Sales | what_if | depends on [WIF Units Returned_1], which is not translated |
| WIF Same | what_if | return_rate is not one aggregate: a window applies to one aggregate only |
| WIF Forecast | what_if | depends on [WIF Profit], which is not translated |
| WIF Total Forecast | context_removal | reads [wif_forecast], which is not translated in this view |
| WIF Total Profit | context_removal | reads [wif_profit], which is not translated in this view |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | depends on [WIF Forecast], which is not translated |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | depends on [Product Top N], which is not translated |
| Info Tooltip | display | a text literal (display only, not a number) |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | a text literal (display only, not a number) |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales per Customer | arithmetic | No matching pattern |
| Bike Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Large Order Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Share of All Products | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales Rolling 3 Months | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Margin Band | display | a conditional text result (display only, not a number) |
| Selected Metric | selected_value | references table Metric_Selector, which the model does not have |
| Channel Weighted Sales | switch | No matching pattern |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | a conditional text result (display only, not a number) |
