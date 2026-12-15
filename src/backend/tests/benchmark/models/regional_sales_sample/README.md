# Benchmark model: regional_sales_sample

The Power BI sample "Regional Sales Sample" from Microsoft: one opportunities fact (a CRM pipeline) with an owner dimension. Its 15 measures add the DAX that the first model lacks: `SUMX` and `AVERAGEX` iterators, `FILTER` inside `CALCULATE`, `VAR` blocks, `COUNTAX` with `KEEPFILTERS`, `MROUND`, and a `SELECTEDVALUE` over a disconnected table.

## Origin and license

- **Origin.** Microsoft's public sample report `powerbi-service-samples/Regional Sales Sample.pbix` in the repository `github.com/microsoft/powerbi-desktop-samples`. Retrieved 2026-12-08 from the default branch, commit `5b70f421`. The file itself is not in this folder.
- **Copyright and license.** The repository's `LICENSE` file is the MIT License: "Copyright (c) Microsoft Corporation. All rights reserved." The MIT License permits use, copying, modification and redistribution of the copy, provided the copyright notice and the permission notice are kept. This folder keeps the copyright line above and is itself under the MIT License, with the same notice.
- **What is taken.** The DAX of the measures, the names of the measures, tables and columns, and one relationship. Two tables are kept: `Opportunities` and `Owners`.
- **What is not taken.** The sample's data, its Power Query (which reads workbooks from a Microsoft SharePoint site; that address is not carried here), its report pages and its images.
- **Changes.** The DAX is kept as written, with line breaks joined into one line and the DAX line comments removed (one comment sits inside a `FILTER` and would otherwise hide the rest of it). The `mquery.json` SQL and the relationship are written for this benchmark.
- **Left out.** The sample's other tables (`Accounts`, `Products`, `Territories`, `Campaigns`, `Industries`, `Contacts`, `Opportunity Calendar`) are read by no kept measure. `Opportunity Forecast Adjustment` is a what-if parameter table of the sample whose values are not in this folder, so `Forecast Adjustment Value` is not translated and the two measures that read it are translated without it (see below).
- **Data.** None. A live run needs source tables with these names and columns, which this folder does not provide.

## Files

| File | Generator argument | Content |
|---|---|---|
| `measures.json` | `measures_json` | The 15 measures with their DAX and the table each is allocated to |
| `mquery.json` | `mquery_json` | One query per kept table, as SQL on `main.kasal_benchmark_regional_sales` |
| `relationships.json` | `relationships_json` | `Opportunities` to `Owners` |
| `config.json` | `config_json` | Empty: the generator's defaults |
| `inventory.json` | none | The expected inventory: each measure's class and the counts below |
| `roles.json` | none | Empty: the sample has no row-level security roles |

Not in this folder: `source_tables.sql`, for the reasons above.

## Expected inventory

15 measures, no calculation group, no RLS role.

| Class | Measures | Names |
|---|---|---|
| `aggregate` | 1 | Opportunity Count |
| `arithmetic` | 5 | Forecast %, Forecast, Close %, Rev Goal, Forecast by Win/Loss Ratio |
| `calculate_filter` | 3 | Opportunity Count In Pipeline, Count of Won, Count of Lost |
| `display` | 1 | Fcst adj slicer alt text |
| `iterator` | 4 | Revenue Won, Revenue In Pipeline, Revenue Open, Revenue Won Average Deal Size |
| `selected_value` | 1 | Forecast Adjustment Value |

What the classes stand for:

- `aggregate`: a row count (`COUNTAX` over the whole table).
- `arithmetic`: arithmetic over other measures, with `DIVIDE`, `MROUND`, `IF` or a `VAR`.
- `calculate_filter`: `CALCULATE` or `COUNTAX` over `FILTER` with a status condition.
- `display`: text, not a number. A correct migration leaves it out.
- `iterator`: `SUMX` or `AVERAGEX` over the fact, with or without a filter.
- `selected_value`: `SELECTEDVALUE` over a disconnected table.

`tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when `inventory.json` and `measures.json` disagree.

## Known translation defects found by the benchmark

The rules translate `Revenue In Pipeline`, `Revenue Open` and `Rev Goal` to `SUM(source.Value)`. Their DAX filters the opportunities by status and stage, and `Revenue In Pipeline` and `Revenue Open` add the forecast adjustment. The translation drops the filter, so these three counted as translated are wrong. They are kept in the result as the translator produced them. See [the benchmark page](../../../../../docs/powerbi/benchmark.md#what-the-regional-sample-exposed).

## Live run

Not done. It needs a Power BI semantic model built from this definition and published to a workspace, and source tables named as in `mquery.json` on a SQL warehouse. Neither exists for this model. See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
