# Benchmark results

- Date: 2026-12-08
- Kasal commit: e3b0dae22
- LLM endpoint: none (deterministic translation)
- Kind of run: offline, deterministic translation only, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 1 | n/a | n/a | n/a | n/a | n/a | 0.78 s |
| regional_sales_sample | 15 | 6 | 9 | n/a | n/a | n/a | n/a | n/a | 0.02 s |
| sales_returns_sample | 58 | 18 | 40 | n/a | n/a | n/a | n/a | n/a | 0.04 s |
| synthetic_retail | 34 | 19 | 15 | n/a | n/a | n/a | n/a | n/a | 0.04 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## regional_sales_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue In Pipeline | iterator | references table Opportunity Forecast Adjustment, which the model does not have |
| Forecast % | arithmetic | No matching pattern |
| Forecast | arithmetic | No matching pattern |
| Revenue Open | iterator | references table Opportunity Forecast Adjustment, which the model does not have |
| Rev Goal | arithmetic | No matching pattern |
| Forecast Adjustment Value | selected_value | references table Opportunity Forecast Adjustment, which the model does not have |
| Revenue Won Average Deal Size | iterator | No matching pattern |
| Forecast by Win/Loss Ratio | arithmetic | No matching pattern |
| Fcst adj slicer alt text | display | references table Opportunity Forecast Adjustment, which the model does not have |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | No matching pattern |
| Product Sales Top 3 | arithmetic | No matching pattern |
| Product Sales Other | arithmetic | No matching pattern |
| Store Top N | rank | No matching pattern |
| Store Sales Other | arithmetic | No matching pattern |
| Store Sales Top 3 | arithmetic | No matching pattern |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | No matching pattern |
| Product Returns Other | arithmetic | No matching pattern |
| Product Returns Top 3 | arithmetic | No matching pattern |
| StoreR Top N | rank | No matching pattern |
| Store Returns Other | arithmetic | No matching pattern |
| Returns Sales Top 3 | arithmetic | No matching pattern |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | references table % Return Rate, which the model does not have |
| WIF Units Returned | what_if | No matching pattern |
| WIF Units Returned Average | what_if | DIVIDE sub-expression not translatable |
| WIF Units Returned Difference | what_if | No matching pattern |
| WIF Units Returned_1 | what_if | Untranslatable CALCULATE filter: ALLSELECTED('Calendar'[Date]) |
| WIF Units Returned_2 | what_if | Untranslatable CALCULATE filter: ALLSELECTED('Calendar'[Date]) |
| WIF Adjusted Units Returned | what_if | references table % Return Rate, which the model does not have |
| WIF Adjusted Net Sales | what_if | references table % Return Rate, which the model does not have |
| WIF Profit | what_if | No matching pattern |
| Profit Difference | arithmetic | DIVIDE sub-expression not translatable |
| WIF Adjusted Sales | what_if | No matching pattern |
| WIF Sales | context_removal | Untranslatable CALCULATE filter: ALL('Calendar'[Date].[Month]) |
| WIF Same | what_if | Untranslatable CALCULATE filter: ALL(Store[Type]),ALL(Store[Store]) |
| WIF Forecast | what_if | No matching pattern |
| WIF Total Forecast | context_removal | Untranslatable CALCULATE filter: ALL('Calendar'[Date].[Month]) |
| WIF Total Profit | context_removal | Untranslatable CALCULATE filter: ALL('Calendar'[Date].[Month]) |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | DIVIDE sub-expression not translatable |
| Profit Indicator | display | FORMAT function (display-only) |
| Total Return Rate | context_removal | Untranslatable CALCULATE filter: ALL('Calendar'[Date].[Month]) |
| Association | display | No matching pattern |
| Info Tooltip | display | No matching pattern |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | No matching pattern |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales per Customer | arithmetic | No matching pattern |
| Discounted Sales | iterator | No matching pattern |
| Bike Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Large Order Sales | calculate_filter | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales All Channels | context_removal | Untranslatable CALCULATE filter: ALL(Sales[channel]) |
| Share of All Products | context_removal | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Sales Rolling 3 Months | time_intelligence | TODO — not emitted (would be silently wrong/invalid: untranslated DAX (SUMX/FILTER/CALCULATE)). Original DAX needs manual translation. |
| Margin Band | switch | No matching pattern |
| Selected Metric | switch | references table Metric_Selector, which the model does not have |
| Channel Weighted Sales | switch | No matching pattern |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | No matching pattern |
