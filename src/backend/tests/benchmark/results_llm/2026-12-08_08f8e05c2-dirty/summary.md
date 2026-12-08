# Benchmark results

- Date: 2026-12-08
- Kasal commit: 08f8e05c2-dirty
- LLM endpoint: databricks-claude-sonnet-4-5
- Kind of run: offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled

`n/a` means the run did not produce the number. It is not zero.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % | Share at the bar | Run time |
|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 7 | 2 | n/a | n/a | n/a | n/a | n/a | 19.2 s |
| regional_sales_sample | 15 | 12 | 3 | n/a | n/a | n/a | n/a | n/a | 36 s |
| sales_returns_sample | 58 | 6 | 52 | n/a | n/a | n/a | n/a | n/a | 94.8 s |
| synthetic_retail | 34 | 22 | 12 | n/a | n/a | n/a | n/a | n/a | 46.7 s |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Revenue YTD | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence function TOTALYTD requires validation of fiscal calendar grain and period columns before tra |
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## regional_sales_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Forecast % | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Measure references [Rev Goal] which has not been translated or provided. Need Rev Goal definition to complete  |
| Forecast Adjustment Value | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE is a slicer-driven parameter read, not an aggregatable measure. Define the adjustment as a dashboard paramete |
| Fcst adj slicer alt text | display | LLM declined [display_layer] — display/formatting only — not a data measure; String concatenation for UI labels is display-layer logic. Not a metric definition |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Product Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; ISINSCOPE and RANKX are display-layer constructs with no metric view equivalent. Define net_sales as a measure and let the  |
| Product Sales Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires source-view precompute: ROW_NUMBER() OVER (PARTITION BY <product_grain> ORDER BY SUM(net_sales) DESC) |
| Product Sales Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires source-view precompute: ROW_NUMBER() OVER (PARTITION BY <product_grain> ORDER BY SUM(net_sales) DESC) |
| Net Sales PM | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. PREVIOUSMONTH requires a validated period column and lag count. Set  |
| Last 2 Months Net Sales | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Net Sales PM] requires prior-period logic (LAG or calendar self-joi |
| Store Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; RANKX is a display-layer ranking operation with no metric view equivalent. Define net_sales and let the BI tool rank stores |
| Store Sales Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires source-view precompute: ROW_NUMBER() OVER (PARTITION BY <store_grain> ORDER BY SUM(net_sales) DESC) A |
| Store Sales Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Requires source-view precompute: ROW_NUMBER() OVER (PARTITION BY <store_grain> ORDER BY SUM(net_sales) DESC) A |
| Net Sales Variance | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Net Sales PM] requires prior-period logic, which is disabled per th |
| Net Sales Variance % | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Net Sales PM] requires prior-period logic, which is disabled per th |
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold PM | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. PREVIOUSMONTH requires a validated period column and lag count. Set  |
| Units Sold Variance % | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Units Sold PM] requires prior-period logic, which is disabled per t |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns PM | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. PREVIOUSMONTH requires a validated period column and lag count. Set  |
| Last 2 Months Returns | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Returns PM] requires prior-period logic, which is disabled per the  |
| Returns Variance | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Returns PM] requires prior-period logic, which is disabled per the  |
| Returns Variance % | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence NOT validated this run. [Returns PM] requires prior-period logic, which is disabled per the  |
| Units Returned PM | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. PREVIOUSMONTH requires a validated period column and lag count. Set  |
| Units Returned Variance % | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Measure requires prior-period comparison (PM = prior month). Time-intelligence translation declined per user d |
| Returns Indicator | display | FORMAT function (display-only) |
| ProductR Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; ISINSCOPE and RANKX are display-layer constructs with no metric view equivalent. Define returns as a measure and let the BI |
| Product Returns Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [ProductR Top N] ranking measure. Rankings are not expressible inline in metric views; requires sou |
| Product Returns Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [ProductR Top N] ranking measure. Rankings are not expressible inline in metric views; requires sou |
| StoreR Top N | rank | LLM declined [display_layer] — display/formatting only — not a data measure; RANKX is a display-layer ranking operation with no metric view equivalent. Define returns and let the BI tool rank stores b |
| Store Returns Other | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [StoreR Top N] ranking measure. Rankings are not expressible inline in metric views; requires sourc |
| Returns Sales Top 3 | arithmetic | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [StoreR Top N] ranking measure. Rankings are not expressible inline in metric views; requires sourc |
| Units Returned Indicator | display | FORMAT function (display-only) |
| % Return Rate Value | selected_value | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE on a disconnected slicer table is display-layer logic with no metric view equivalent. The slicer value should |
| WIF Units Returned | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Average depends on a chain of unavailable measures |
| WIF Units Returned Average | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Units Returned Difference depends on unavailable measures |
| WIF Units Returned Difference | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measures: WIF Units Returned_1 and WIF Units Returned_2 are not available in the MEASURE() reference list |
| WIF Units Returned_1 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALLSELECTED over Calendar[Date] is a coarser-LOD pattern that requires a validated date dimension grain. Time- |
| WIF Units Returned_2 | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALLSELECTED(Calendar[Date]) requires a window measure with range: all (coarser LOD), but this is an approximat |
| WIF Adjusted Units Returned | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on '% Return Rate'[% Return Rate Value], a slicer-controlled parameter from a disconnected table. Para |
| WIF Adjusted Net Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on '% Return Rate'[% Return Rate Value] parameter. Parameter tables are not expressible in metric view |
| WIF Profit | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Same] and [WIF Adjusted Net Sales], both of which require architecture changes (parameter mate |
| Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Adjusted Sales is not available in the MEASURE() reference list |
| WIF Adjusted Sales | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [WIF Units Returned_1], which is not defined in the available measures or this batch. Cannot transl |
| WIF Sales | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALL over Calendar[Date].[Month] is a coarser-LOD pattern that requires a validated month dimension grain. Time |
| WIF Same | what_if | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Depends on [% Return Rate Value] parameter and ALL(Store[Type], Store[Store]) coarser-LOD pattern. Both requir |
| WIF Forecast | what_if | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the MEASURE() reference list |
| WIF Total Forecast | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (which depends on WIF Profit) is not available in the MEASURE() reference list |
| WIF Total Profit | context_removal | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Profit is not available in the MEASURE() reference list |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | LLM declined [unsupported] — no UC metric-view equivalent; Missing prerequisite measure: WIF Forecast (which depends on WIF Profit) is not available in the MEASURE() reference list |
| Profit Indicator | display | FORMAT function (display-only) |
| Total Return Rate | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALL(Calendar[Date].[Month]) requires a window measure with range: all over the month dimension, but the calend |
| Association | display | LLM declined [unsupported] — no UC metric-view equivalent; Measure produces a text string via CONCATENATE, then attempts VALUE() cast. Metric view measures must be numeric aggregations. This is displa |
| Info Tooltip | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string for tooltip/label is display-layer content with no metric view equivalent. Handle in the dashboard layer |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | LLM declined [display_layer] — display/formatting only — not a data measure; Literal string for tooltip/label is display-layer content with no metric view equivalent. Handle in the dashboard layer |

## synthetic_retail: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Sales All Channels | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); ALL(dimension) coarser-LOD pattern requires window measure with range: all. Define a separate window measure:  |
| Share of All Products | context_removal | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); REMOVEFILTERS(Product) coarser-LOD pattern requires window measure with range: all over product dimension. Def |
| Sales YTD | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. TOTALYTD requires period-aware window function or calendar self-join |
| Sales Previous Month | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. PREVIOUSMONTH requires period-shift logic (LAG or calendar join) tha |
| Sales Rolling 3 Months | time_intelligence | LLM declined [architecture_change] — needs a source-model change (not expressible as-is); Time-intelligence not validated this run. DATESINPERIOD trailing window requires period-aware window measure t |
| Margin Band | switch | LLM declined [display_layer] — display/formatting only — not a data measure; Conditional banding on an aggregated measure is display-layer logic. Apply the CASE WHEN logic in the dashboard/visual laye |
| Selected Metric | switch | LLM declined [display_layer] — display/formatting only — not a data measure; SELECTEDVALUE slicer dispatch is display-layer logic. Define each option as a separate measure (sales_amount, gross_margin, |
| Return Rate | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Sales After Returns | cross_fact | cross-fact: its columns span the tables Returns, Sales |
| Net Value (renamed columns) | renamed_column | reads columns that are in no table of the input: netvalue |
| Sales Label | display | FORMAT function (display-only) |
| Margin Colour | display | LLM declined [display_layer] — display/formatting only — not a data measure; Display-layer logic (conditional color formatting) has no metric view equivalent. Use the underlying measure MEASURE(gross_ |
