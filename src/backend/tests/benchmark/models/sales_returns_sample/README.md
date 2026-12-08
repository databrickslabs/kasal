# Benchmark model: sales_returns_sample

The Power BI sample "Sales & Returns Sample v201912" from Microsoft: a sales fact with a status (`Sold` or `Returned`), a product and a store dimension, a calendar, and an association table. Its 58 measures are the DAX variety of a real report: `CALCULATE` filters, `PREVIOUSMONTH` time intelligence, `RANKX` inside `SWITCH(TRUE())`, a what-if analysis built on `ALLSELECTED`, and display measures.

## Origin and license

- **Origin.** Microsoft's public sample report `Sample Reports/Sales & Returns Sample v201912.pbix` in the repository `github.com/microsoft/powerbi-desktop-samples`. Retrieved 2026-12-08 from the default branch, commit `5b70f421`. The `.pbix` file has blob id `e42127ea`. The file itself is not in this folder.
- **Copyright and license.** The repository's `LICENSE` file is the MIT License: "Copyright (c) Microsoft Corporation. All rights reserved." The MIT License permits use, copying, modification and redistribution of the copy, provided the copyright notice and the permission notice are kept. This folder keeps the copyright line above and is itself under the MIT License, with the same notice.
- **What is taken.** The DAX of the measures, the names of the measures, tables and columns, and the relationships. The model keeps only the five tables that the measures or the relationships read, and only the columns they read (plus the key of the fact).
- **What is not taken.** The sample's data, its Power Query (which reads Excel files from one author's computer), its report pages and its images.
- **Changes.** The DAX is kept as written, with its line breaks joined into one line. The `Info Tooltip` and `Info Tooltip 2` measures return an external image address in the sample; the address is replaced by the text `image link removed`, so that the folder holds no address. The `mquery.json` SQL and the relationships are written for this benchmark: the sample's own queries are not SQL.
- **Data.** None. A live run needs source tables with these names and columns, which this folder does not provide.

## Files

| File | Generator argument | Content |
|---|---|---|
| `measures.json` | `measures_json` | The 58 measures with their DAX and the table each is allocated to |
| `mquery.json` | `mquery_json` | One query per kept table, as SQL on `main.kasal_benchmark_sales_returns` |
| `relationships.json` | `relationships_json` | `Sales` to `Product`, `Store` and `Calendar`; `Association` to `Product` |
| `config.json` | `config_json` | `model_tables`: the tables of the model, the disconnected what-if table `% Return Rate` included (see below) |
| `inventory.json` | none | The expected inventory: each measure's class and the counts below |
| `roles.json` | none | Empty: the sample has no row-level security roles |

Not in this folder: `source_tables.sql`. The sample's data is not redistributed, and no live run of this model has been made.

Two relationships of the sample are left out: `Customer` to `Sales` (the `Customer` table is not read by any measure) and `Association` to `Associated Product` (the table is not read either).

**The what-if table `% Return Rate`.** The sample has a disconnected what-if parameter table, `'% Return Rate'`, a calculated table `GENERATESERIES(0, 60, 1)` with the `ParameterMetadata` annotation. Its measure `% Return Rate Value` is `SELECTEDVALUE('% Return Rate'[% Return Rate])/100`, and the what-if measures read that measure. The table is in the Power BI model (checked with `pbixray` on the published sample, `DataModel` tables and `dax_tables`), but it is not in the `measures.json`, `mquery.json` or `relationships.json` of this folder, because a calculated table has no Power Query and no relationship. The live pipeline-config step records every table of the model in `model_tables`, so this folder's `config.json` now does the same, with the table listed. Before, the translator read the table as missing and reported three measures as "references table % Return Rate, which the model does not have".

**Not fixed: the default of the what-if parameter.** The model does not store one. The report's numeric input starts at 25 and its action buttons set 23 and 25, so no single default can be taken from the file. Without a default the measure has no value, and the what-if measures that read it stay untranslated. The `slicer_parameters` feature does not cover a numeric parameter (its defaults are text options, and a `SELECTEDVALUE` with no alternate has none).

## Expected inventory

58 measures, no calculation group, no RLS role.

| Class | Measures | Names |
|---|---|---|
| `arithmetic` | 20 | Product Sales Top 3, Product Sales Other, Last 2 Months Net Sales, Store Sales Other, Store Sales Top 3, Net Sales Variance, Net Sales Variance %, Units Sold Variance %, Last 2 Months Returns, Returns Variance, Returns Variance %, Units Returned Variance %, Product Returns Other, Product Returns Top 3, Store Returns Other, Returns Sales Top 3, Return Rate, WIF Price per Unit, Profit Difference, WIF Profit Difference |
| `calculate_filter` | 4 | Net Sales, Units Sold, Returns, Units Returned |
| `context_removal` | 4 | WIF Sales, WIF Total Forecast, WIF Total Profit, Total Return Rate |
| `display` | 10 | Net Sales Indicator, Units Sold Indicator, Returns Indicator, Units Returned Indicator, Net Sales Label, Profit Indicator, Association, Lift Label, Info Tooltip, Info Tooltip 2 |
| `rank` | 4 | Product Top N, Store Top N, ProductR Top N, StoreR Top N |
| `selected_value` | 1 | % Return Rate Value |
| `time_intelligence` | 4 | Net Sales PM, Units Sold PM, Returns PM, Units Returned PM |
| `what_if` | 11 | WIF Units Returned, WIF Units Returned Average, WIF Units Returned Difference, WIF Units Returned_1, WIF Units Returned_2, WIF Adjusted Units Returned, WIF Adjusted Net Sales, WIF Profit, WIF Adjusted Sales, WIF Same, WIF Forecast |

What the classes stand for:

- `arithmetic`: arithmetic over other measures, with `DIVIDE`, `IF` or a `VAR`.
- `calculate_filter`: `CALCULATE` with a filter on a column of the fact.
- `context_removal`: `CALCULATE` with `ALL` over a dimension, which removes the report's filter.
- `display`: text, formatting or a literal, not a number. A correct migration leaves these out.
- `rank`: `RANKX` inside `SWITCH(TRUE())` with `ISINSCOPE`.
- `selected_value`: `SELECTEDVALUE` over the disconnected table of the sample.
- `time_intelligence`: `CALCULATE` with `PREVIOUSMONTH`.
- `what_if`: the measures of the sample's what-if analysis (`ALLSELECTED`, `DISTINCTCOUNT`, the disconnected table). The class is assigned from the DAX, by reading, not by a rule.

`tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when `inventory.json` and `measures.json` disagree.

## Live run

Not done. It needs a Power BI semantic model built from this definition and published to a workspace, and source tables named as in `mquery.json` on a SQL warehouse. Neither exists for this model. See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
