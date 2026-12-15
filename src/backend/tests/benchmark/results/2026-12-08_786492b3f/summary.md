# Benchmark results

- Date: 2026-12-08
- Kasal commit: 786492b3f
- LLM endpoint: none (deterministic translation)
- Kind of run: offline, deterministic translation only, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 1 | n/a | n/a | n/a | n/a | n/a | 1.01 s |
| regional_sales_sample | 15 | 6 | 9 | n/a | n/a | n/a | n/a | n/a | 0.02 s |
| sales_returns_sample | 58 | 19 | 39 | n/a | n/a | n/a | n/a | n/a | 0.05 s |
| synthetic_retail | 34 | 20 | 14 | n/a | n/a | n/a | n/a | n/a | 0.04 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## regional_sales_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue In Pipeline | iterator | references table Opportunity Forecast Adjustment, which the model does not have |
| Forecast % | arithmetic | depends on [Revenue In Pipeline], which is not translated |
| Forecast | arithmetic | depends on [Revenue In Pipeline], which is not translated |
| Revenue Open | iterator | references table Opportunity Forecast Adjustment, which the model does not have |
| Rev Goal | arithmetic | No matching pattern |
| Forecast Adjustment Value | selected_value | references table Opportunity Forecast Adjustment, which the model does not have |
| Revenue Won Average Deal Size | iterator | a row iterator over a measure (AVERAGEX / SUMX of [Measure]): a view aggregate cannot iterate a measure |
| Forecast by Win/Loss Ratio | arithmetic | depends on [Revenue Open], which is not translated |
| Fcst adj slicer alt text | display | references table Opportunity Forecast Adjustment, which the model does not have |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | RANKX over a dimension (a rank among its members): a metric view ranks the rows of a query, not the members of a dimension (probed: a filter or a second grouping changes the ranked set), so it has no  |
| Product Sales Top 3 | arithmetic | depends on [Product Top N], which is not translated |
| Product Sales Other | arithmetic | depends on [Product Top N], which is not translated |
| Store Top N | rank | RANKX over a dimension (a rank among its members): a metric view ranks the rows of a query, not the members of a dimension (probed: a filter or a second grouping changes the ranked set), so it has no  |
| Store Sales Other | arithmetic | depends on [Store Top N], which is not translated |
| Store Sales Top 3 | arithmetic | depends on [Store Top N], which is not translated |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | RANKX over a dimension (a rank among its members): a metric view ranks the rows of a query, not the members of a dimension (probed: a filter or a second grouping changes the ranked set), so it has no  |
| Product Returns Other | arithmetic | depends on [ProductR Top N], which is not translated |
| Product Returns Top 3 | arithmetic | depends on [ProductR Top N], which is not translated |
| StoreR Top N | rank | RANKX over a dimension (a rank among its members): a metric view ranks the rows of a query, not the members of a dimension (probed: a filter or a second grouping changes the ranked set), so it has no  |
| Store Returns Other | arithmetic | depends on [StoreR Top N], which is not translated |
| Returns Sales Top 3 | arithmetic | depends on [StoreR Top N], which is not translated |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | SELECTEDVALUE (requires slicer context) |
| WIF Units Returned | what_if | depends on [WIF Units Returned Average], which is not translated |
| WIF Units Returned Average | what_if | depends on [WIF Units Returned Difference], which is not translated |
| WIF Units Returned Difference | what_if | depends on [WIF Units Returned_1], which is not translated |
| WIF Units Returned_1 | what_if | ALLSELECTED('Calendar'[Date]): ALLSELECTED keeps the visual's own selection, which no window of the view expresses (not translated) |
| WIF Units Returned_2 | what_if | ALLSELECTED('Calendar'[Date]): ALLSELECTED keeps the visual's own selection, which no window of the view expresses (not translated) |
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
| Total Return Rate | context_removal | return_rate is not one aggregate: a window applies to one aggregate only |
| Association | display | depends on [Product Top N], which is not translated |
| Info Tooltip | display | a text literal (display only, not a number) |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | a text literal (display only, not a number) |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales per Customer | arithmetic | No matching pattern |
| Discounted Sales | iterator | No matching pattern |
| Bike Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Large Order Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Share of All Products | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales Rolling 3 Months | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Margin Band | switch | a conditional text result (display only, not a number) |
| Selected Metric | switch | references table Metric_Selector, which the model does not have |
| Channel Weighted Sales | switch | No matching pattern |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | a conditional text result (display only, not a number) |
