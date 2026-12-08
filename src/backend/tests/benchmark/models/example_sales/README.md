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

## Live run without Power BI

`reference_sql.yml` holds reference values for the eight translated measures: plain SQL on `samples.tpch`, written from the meaning of each DAX measure (a total and a monthly group-by each; Net Revenue YTD and Net Revenue PY by month only, because their window measures are read by month). `kasal.yml` deploys the views, checks them, and compares every cell with the reference. A cell empty on both sides is neither compared nor matching; a measure with no compared cell is reported as not compared:

1. Create the source tables in a scratch schema. Run `source_tables.sql` with `main.kasal_benchmark_example_sales` replaced by your scratch schema, **and give the four tables names that differ from the view names**. The generator names the fact view `fact_sales` and the targets view `sales_targets`, the same as the tables in `source_tables.sql`; in one schema the deploy fails, because a view cannot replace a table. Prefix the tables (for example `src_fact_sales`) and change the `mquery.json` SQL to match, in a copy, not in this folder.
2. Generate, deploy and check the views with the runs `benchmark`, `benchmark_deploy` and `benchmark_check` of a `kasal` project (`inputs` = this folder's JSON files, with `use_llm_fallback: false` and `enable_reconciliation: false`).
3. Compare with the reference and record the result:

    ```bash
    python -m kasal.sdk.benchmark compare-reference out/benchmark --deploy-dir out/benchmark_deploy \
        --spec src/backend/tests/benchmark/models/example_sales/reference_sql.yml \
        --warehouse-id <id> --profile DEFAULT --out out/reference.json
    python -m kasal.sdk.benchmark record out --model example_sales --generate-run benchmark \
        --deploy-run benchmark_deploy --check-run benchmark_check \
        --reconciliation out/reference.json --inventory src/backend/tests/benchmark/models/example_sales/inventory.json \
        --results src/backend/tests/benchmark/results_live
    ```

This is a comparison with the **source data**, not with Power BI: a matching result says the views compute what the reference SQL computes. The record is labelled `reference`, and the gate does not compare it with a result that was compared with Power BI.

## Live run with Power BI

Not done yet: the publish below was attempted on 2026-12-08 and the workspace refused the model (see the last paragraph of this section). It needs:

1. The source tables in a scratch schema, with names that differ from the view names. Build them with `source_tables.sql` (its schema and its table names changed in a copy), or prefix them as `src_` as the publish command expects.
2. A Power BI semantic model built from this folder's JSON files and the rows of those tables, published with a service principal. The command builds the model (TMSL, `model.bim`) and its rows inline, so a refresh needs no data-source credential:

    ```bash
    python -m kasal.sdk.benchmark publish-powerbi src/backend/tests/benchmark/models/example_sales \
        --name kasal_benchmark_example_sales --workspace-id <workspace id> \
        --source-schema <catalog.scratch_schema> --table-prefix src_ \
        --warehouse-id <warehouse id> --profile DEFAULT --out out/published.json
    ```

    It reads the service principal's tenant, client id and secret from the `KASAL_SECRET_*` environment variables the migration walkthrough uses, refuses a name without the `kasal_benchmark_` prefix, never overwrites a model of that name, and checks that the model answers a query. `drop-powerbi` deletes it again.
3. In `kasal.yml`: `${var:workspace_id}` and `${var:dataset_id}` of that model, `${var:catalog}`, `${var:schema_name}` (a scratch schema) and `${var:warehouse_id}`.

The first attempt, on 2026-12-08, stopped at step 2: the Fabric create call answered `Dataset_Import_FailedToImportDataset: Dataset Workload failed to import the dataset ... Model (or item) count exceed the maximum limit` (the same answer after a retry). Nothing was created. Until that limit is cleared, the comparison with Power BI has no result.

See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
