# Benchmark results

- Date: 2026-12-09
- Kasal commit: c81d224fa
- LLM endpoint: none (deterministic translation)
- Kind of run: live: deployed, checked and compared with Power BI, live: deployed, checked and compared with reference SQL on the source tables, not with Power BI

`n/a` means the run did not produce the number. It is not zero.

Business measures leave out the classes `display` (text built for the page) and `selected_value` (a slicer reader): a metric view cannot hold them as a number. The business figures come first; the gate judges the all-measures figures.

| Model | Business measures | Translated | Share | At or above 90 % | Share at the bar | All measures | Translated | Compared | At or above 90 % | Share at the bar | Cells compared | Cells matching | Run time | Exact | Stated difference | Business exact | Business stated difference |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| example_sales | 9 | 8 | 88.9 % | 8 | 88.9 % | 9 | 8 | 8 | 8 | 88.9 % | 646 | 634 | 70.9 s | 6 | 2 | 6 | 2 |
| sales_returns_sample | 47 | 33 | 70.2 % | 33 | 70.2 % | 58 | 34 | 34 | 34 | 58.6 % | 869 | 869 | 100.8 s | 18 | 16 | 17 | 16 |

## example_sales: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| aggregate | yes | 3 | 3 | 3 |
| arithmetic | yes | 3 | 3 | 3 |
| cross_fact | yes | 1 | 0 | 0 |
| time_intelligence | yes | 2 | 2 | 2 |

## sales_returns_sample: measures by class

| Class | Business | In scope | Translated | At or above 90 % |
|---|---|---|---|---|
| arithmetic | yes | 20 | 18 | 18 |
| calculate_filter | yes | 4 | 4 | 4 |
| context_removal | yes | 4 | 2 | 2 |
| rank | yes | 4 | 4 | 4 |
| time_intelligence | yes | 4 | 4 | 4 |
| what_if | yes | 11 | 1 | 1 |
| display | no | 10 | 0 | 0 |
| selected_value | no | 1 | 1 | 1 |

## example_sales: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Revenue vs Target % | cross_fact | cross-fact: its columns span the tables Fact_Sales, Sales_Targets |

## sales_returns_sample: untranslated measures

| Measure | Class | Reason |
|---|---|---|
| Net Sales Indicator | display | FORMAT function (display-only) |
| Units Sold Indicator | display | FORMAT function (display-only) |
| Returns Indicator | display | FORMAT function (display-only) |
| Units Returned Indicator | display | FORMAT function (display-only) |
| WIF Units Returned | what_if | depends on [WIF Units Returned Average], which is not translated |
| WIF Units Returned Average | what_if | depends on [WIF Units Returned Difference], which is not translated |
| WIF Units Returned Difference | what_if | depends on [WIF Units Returned_1], which is not translated |
| WIF Units Returned_1 | what_if | ALLSELECTED('Calendar'[Date]): keeps the report's selections, which range: all drops too; no window of the view expresses it (not translated) |
| WIF Units Returned_2 | what_if | ALLSELECTED('Calendar'[Date]): keeps the report's selections, which range: all drops too; no window of the view expresses it (not translated) |
| WIF Adjusted Units Returned | what_if | DIVIDE sub-expression not translatable |
| WIF Profit | what_if | uses a measure with removed filter context that is not in this view |
| Profit Difference | arithmetic | depends on [WIF Adjusted Sales], which is not translated |
| WIF Adjusted Sales | what_if | depends on [WIF Units Returned_1], which is not translated |
| WIF Same | what_if | return_rate is not one aggregate: a window applies to one aggregate only |
| WIF Forecast | what_if | uses a measure with removed filter context that is not in this view |
| WIF Total Forecast | context_removal | wif_forecast is not one aggregate: a window applies to one aggregate only |
| WIF Total Profit | context_removal | wif_profit is not one aggregate: a window applies to one aggregate only |
| Net Sales Label | display | FORMAT function (display-only) |
| WIF Profit Difference | arithmetic | uses a measure with removed filter context that is not in this view |
| Profit Indicator | display | FORMAT function (display-only) |
| Association | display | depends on [Product Top N], which is not translated |
| Info Tooltip | display | a text literal (display only, not a number) |
| Lift Label | display | FORMAT function (display-only) |
| Info Tooltip 2 | display | a text literal (display only, not a number) |
