# Benchmark model: example_sales

A small synthetic sales model on the Databricks sample data `samples.tpch`: one fact, two dimensions, a targets table and nine measures.

## Origin and license

- **Origin.** The model is the synthetic "Example Sales" model of a Power BI migration kit, where it shows what a migrated model looks like. Its tables, columns, relationships, measure names and the RLS role are ported from that kit. The kit holds the migrated side only (tables and one metric view), so the Power BI side in this folder (the DAX of the nine measures and the queries in the generator's input format) was written for this benchmark from the kit's description of each measure.
- **Data.** `samples.tpch` ships with every Databricks workspace. No data is in this folder.
- **License.** Synthetic, written for Kasal, and covered by the repository's license (`src/LICENSE`). It contains nothing from a customer and nothing from a third party.
- **Power BI file.** There is none. A live run needs a Power BI semantic model built from this definition and published to a workspace. See [Live run](#live-run).

## Files

| File | Generator argument | Content |
|---|---|---|
| `measures.json` | `measures_json` | The nine measures with their DAX and the table each is allocated to |
| `mquery.json` | `mquery_json` | One query per Power BI table, already as SQL |
| `relationships.json` | `relationships_json` | `Fact_Sales` to `Dim_Customer` and to `Dim_Calendar` |
| `config.json` | `config_json` | Empty: the generator's defaults |
| `inventory.json` | none | The expected inventory: each measure's class and the counts below |
| `roles.json` | none | The RLS role `Region`. Not read by the offline run |
| `source_tables.sql` | none | Builds the four source tables from `samples.tpch`, for a live run |

Column names are the same in Power BI and in the source tables (`net_revenue`, not `Net Revenue`). Renamed columns are measured by one measure of the model `synthetic_retail`.

## Expected inventory

Nine measures, one RLS role, no calculation group.

| Class | Measures | Names |
|---|---|---|
| `aggregate` | 3 | Order Count, Gross Revenue, Net Revenue |
| `arithmetic` | 3 | Avg Order Value, Discount %, Old Margin % |
| `time_intelligence` | 2 | Net Revenue YTD, Net Revenue PY |
| `cross_fact` | 1 | Revenue vs Target % |

`tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when `inventory.json` and `measures.json` disagree.

## Live run

Not done yet. It needs:

1. The source tables: run `source_tables.sql` on a SQL warehouse (it writes to `main.kasal_benchmark_example_sales`; change the catalog there and in `mquery.json` together).
2. A Power BI semantic model with the tables and measures of this folder, reading those source tables, published to a Power BI workspace.
3. In `kasal.yml`: `${var:workspace_id}` and `${var:dataset_id}` of that model, `${var:catalog}`, `${var:schema_name}` (a scratch schema) and `${var:warehouse_id}`.

See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
