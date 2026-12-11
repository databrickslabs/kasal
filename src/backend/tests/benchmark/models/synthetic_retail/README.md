# Benchmark model: synthetic_retail

**Synthetic.** This model was designed for the benchmark. It is not a Microsoft sample, not a customer model and not derived from either. It exists to put the DAX variety a real report has in front of the translator: time intelligence, `CALCULATE` filters, removed filter context, `SWITCH`, iterators, measures over two facts, display measures, a calculation group and RLS roles.

## Origin and license

- **Origin.** Written from scratch for Kasal. Two facts (`Sales`, `Returns`), three dimensions (`Product`, `Store`, `Calendar`), one table with renamed columns (`Orders_Renamed`) and 35 measures.
- **Data.** None in this folder. `source_tables.sql` generates every row, for a live run.
- **License.** Covered by the repository's license (`src/LICENSE`). It contains nothing from a third party.
- **Why not a Microsoft sample.** The plan for this benchmark names Microsoft's public sample reports. Their repository is public and MIT-licensed, but it holds the reports as binary `.pbix` files only, with no model definition as text. Reading a `.pbix` needs Power BI Desktop or an extraction library, and neither was available when this benchmark was set up. No Microsoft content was copied or reconstructed from memory. See [Adding a Microsoft sample](#adding-a-microsoft-sample).

## Files

| File | Generator argument | Content |
|---|---|---|
| `measures.json` | `measures_json` | The 35 measures with their DAX and the table each is allocated to |
| `mquery.json` | `mquery_json` | One query per Power BI table, already as SQL |
| `relationships.json` | `relationships_json` | Both facts to `Product`, `Store` and `Calendar` |
| `config.json` | `config_json` | The calculation group `Time Calculation` (Current, YTD, PY) |
| `inventory.json` | none | The expected inventory: each measure's class and the counts below |
| `roles.json` | none | Two RLS roles. Not read by the offline run |
| `source_tables.sql` | none | Generates the six source tables, for a live run |

## Expected inventory

35 measures, one calculation group with three items, two RLS roles.

| Class | Measures | Names |
|---|---|---|
| `aggregate` | 8 | Sales Amount, Total Cost, Units Sold, Order Lines, Distinct Customers, Average Unit Price, Largest Order Line, Returned Units |
| `arithmetic` | 4 | Gross Margin, Gross Margin %, Average Selling Price, Sales per Customer |
| `calculate_filter` | 6 | Online Sales, Store Sales, Online Sales %, Bike Sales, Large Order Sales, Returned Online Units |
| `context_removal` | 2 | Sales All Channels, Share of All Products |
| `cross_fact` | 2 | Return Rate, Net Sales After Returns |
| `display` | 3 | Sales Label, Margin Colour, Margin Band |
| `iterator` | 1 | Discounted Sales |
| `renamed_column` | 1 | Net Value (renamed columns) |
| `selected_value` | 2 | Selected Metric, Selected Metric By Number |
| `switch` | 1 | Channel Weighted Sales |
| `time_intelligence` | 5 | Sales YTD, Sales PY, Sales YoY %, Sales Previous Month, Sales Rolling 3 Months |

What the classes stand for:

- `aggregate`: one aggregation of one column, or a row count.
- `arithmetic`: arithmetic over other measures, with `DIVIDE`, `IF` or `VAR`.
- `calculate_filter`: `CALCULATE` with one or more filters, on the fact or on a dimension.
- `context_removal`: `ALL` or `REMOVEFILTERS` (a share of a total).
- `time_intelligence`: year to date, prior year, prior month, rolling window.
- `switch`: `SWITCH` inside an iterator, with a numeric result.
- `selected_value`: reads which value a slicer has selected (`SWITCH(SELECTEDVALUE())`). Not a business measure.
- `iterator`: `SUMX` over a row expression.
- `cross_fact`: reads columns of both facts.
- `renamed_column`: reads a column whose Power BI name differs from the source column (`Net Value` for `net_value`).
- `display`: formatting, colour logic or a text result (`SWITCH(TRUE())` returning a band name), not a number. A correct migration leaves these out, so "untranslated" is the expected outcome for this class.

The calculation group and the RLS roles are part of the model and are not measures: a benchmark record counts the 35 measures only. The generator expands the calculation group into extra measures of its own, which are not counted either.

`tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when `inventory.json` and `measures.json` disagree.

## Live run

Not done yet. It needs:

1. The source tables: run `source_tables.sql` on a SQL warehouse (it writes to `main.kasal_benchmark_synthetic_retail`; change the catalog there and in `mquery.json` together).
2. A Power BI semantic model with the tables, measures, calculation group and roles of this folder, reading those source tables, published to a Power BI workspace.
3. In `kasal.yml`: `${var:workspace_id}` and `${var:dataset_id}` of that model, `${var:catalog}`, `${var:schema_name}` (a scratch schema) and `${var:warehouse_id}`.

## Adding a Microsoft sample

1. **Get the file.** Microsoft publishes its sample reports in the GitHub repository `microsoft/powerbi-desktop-samples` (MIT license; check the `LICENSE` file of the version you download). `AdventureWorks Sales Sample/AdventureWorks Sales.pbix` is the one the plan names. Pick the others for DAX this model lacks.
2. **Publish it** to a Power BI workspace your service principal can read, and note the workspace id and the dataset id.
3. **Export the definition** with Kasal itself, so that the files are what the pipeline really reads: run `kasal run config` against the published model (see [Power BI to metric views without the UI](../../../../../docs/powerbi/03-migration-without-the-ui.md)). It writes `out/config/measures.json`, `out/config/mquery.json` and `out/config/relationships.json`, which are the three files of the same name here, and `out/config/pipeline_config.json`, which is `config.json`.
4. **Add the folder** `models/<name>/` with those four files, an `inventory.json` (every measure with a class) and a `README.md` that names the source, the version or commit you downloaded, and the license. Keep Microsoft's copyright notice in the README, as the MIT license asks.
5. **Run it offline** (`python -m tests.benchmark.offline <name>`) and commit the result with the model.

For a live run the model needs `${var:workspace_id}` and `${var:dataset_id}` (the published sample), `${var:catalog}`, `${var:schema_name}` and `${var:warehouse_id}`, and the sample's data in tables the metric views can read.

See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
