# kasal_bench_hl7 example_sales

## Dashboard Rebuild Coverage

7 visual(s), 100.0% rebuilt (1 filter, 6 mapped). Decorative visuals are counted but are not part of the share.

### Per page

| Page | Visuals | Migrated | By status | Bookmarks / drill-through | Screenshot comparison |
|------|---------|----------|-----------|---------------------------|-----------------------|
| Overview | 4 | 100.0% | 1 filter, 3 mapped | - | - |
| By nation | 2 | 100.0% | 2 mapped | - | - |
| Customer detail | 1 | 100.0% | 1 mapped | - | - |

### Per visual

| Page | Visual | Power BI type | Status | Widget | Note |
|------|--------|---------------|--------|--------|------|
| Overview | year_slicer | slicer | filter | filter-multi-select | filters 1 dataset(s) on 'year' |
| Overview | month_line | lineChart | mapped | line |  |
| Overview | net_revenue_card | card | mapped | counter |  |
| Overview | segment_bar | clusteredBarChart | mapped | bar | grouped by a dimension that is not the calendar's: the calendar's rows show as an empty member (a page filter reaches this widget, so it keeps the metric-view dataset) |
| By nation | nation_table | tableEx | mapped | table | calendar rows left out (kasal_fact_row = 1): the view has a row for every calendar period |
| By nation | variance_card | card | mapped | counter |  |
| Customer detail | customer_table | tableEx | mapped | table | calendar rows left out (kasal_fact_row = 1): the view has a row for every calendar period |
