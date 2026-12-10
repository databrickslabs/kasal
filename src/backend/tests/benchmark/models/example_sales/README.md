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
| `report/` | none | The Power BI report in the public PBIR format: two pages, a drill-through page and one bookmark, on the model's own tables and measures. Published with `publish-report`; not read by any test except the folder checks |
| `powerbi_reference.yml` | none | What `compare-powerbi` compares with the published Power BI model: the measures, their groupings, and the Power BI column of each view dimension |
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

Done once, on 2026-12-09, on a sample of the source rows (see the last paragraphs of this section). It needs:

1. The source tables in a scratch schema, with names that differ from the view names. Build them with `source_tables.sql` (its schema and its table names changed in a copy), or prefix them as `src_` as the publish command expects.
2. A Power BI semantic model built from this folder's JSON files and the rows of those tables, published with a service principal. The command builds the model (TMSL, `model.bim`) and its rows inline, so a refresh needs no data-source credential:

    ```bash
    python -m kasal.sdk.benchmark publish-powerbi src/backend/tests/benchmark/models/example_sales \
        --name kasal_benchmark_example_sales --workspace-id <workspace id> \
        --source-schema <catalog.scratch_schema> --table-prefix src_ \
        --warehouse-id <warehouse id> --profile DEFAULT --out out/published.json
    ```

    It reads the service principal's tenant, client id and secret from the `KASAL_SECRET_*` environment variables the migration walkthrough uses, refuses a name without the `kasal_benchmark_` prefix, never overwrites a model of that name, and checks that the model answers a query. `drop-powerbi` deletes it again.
3. The views generated, deployed and checked as in [Live run without Power BI](#live-run-without-power-bi) (steps 1 and 2), then compared with the published model and recorded:

    ```bash
    python -m kasal.sdk.benchmark compare-powerbi out/benchmark --deploy-dir out/benchmark_deploy \
        --spec src/backend/tests/benchmark/models/example_sales/powerbi_reference.yml \
        --published out/published.json --warehouse-id <id> --profile DEFAULT --out out/powerbi.json
    python -m kasal.sdk.benchmark record out --model example_sales --generate-run benchmark \
        --deploy-run benchmark_deploy --check-run benchmark_check \
        --reconciliation out/powerbi.json --inventory src/backend/tests/benchmark/models/example_sales/inventory.json \
        --results src/backend/tests/benchmark/results_live
    ```

    The Power BI side of each cell is the model's own measure, read with `executeQueries` (`EVALUATE SUMMARIZECOLUMNS(<column>, "value", [<measure>])`); the view side is `MEASURE(<measure>)` by the same dimension. The cells and tolerances are those of the reference comparison. The record is labelled "compared with Power BI".

The inline rows limit the size of the model: publish a sample, and build the views on the same sample. The run of 2026-12-09 used every 2,500th customer of `samples.tpch` with all of their orders (300 customers, 2,960 orders) and a calendar of whole years; its statements are in `results_live/2026-12-09_a646eaefc-dirty/evidence/scratch_source_tables.sql`.

The run of 2026-12-10 compared the same rows again, with the generator option `calendar_rows: calendar` (a row for every calendar day without an order, so the four months after the last order have the to-date total, the prior year and `Discount %` = 1 that Power BI shows) and with `Revenue vs Target %` translated (the total of `Sales_Targets`, which has no relationship, as a constant column of the source): 727 of 727 cells agree. Without the option, 715 of 727. See `results_live/2026-12-10_d02d95694/`. `config.json` stays empty, so the offline run does not use the option.

The generator's own comparison (`enable_reconciliation: true`, the template's `benchmark` run) compares nothing for this model: it needs a period dimension and a second dimension to compare by, and these views have `date_month` and `date_year` only. It deploys the views and reports every measure as not compared (`evidence/generator_reconciliation_not_run.json` of that result).

The first attempt, on 2026-12-08, stopped at step 2: the Fabric create call answered `Dataset_Import_FailedToImportDataset: Dataset Workload failed to import the dataset ... Model (or item) count exceed the maximum limit` (the same answer after a retry), because that workspace held more items than Fabric allows. The run of 2026-12-09 published into a workspace below the limit, on a trial capacity.

## Runbook: from approval to a screenshot comparison

Steps 0, 1 (with `--workspace-name` of an existing workspace, without `--create-workspace`) and 3 have been run against the service; `--create-workspace` and step 2 as written (see the note on the generator's own comparison above: use `compare-powerbi` for this model) have not. Step 4 was run on 2026-12-09 with the three tools called directly, not through `kasal run dashboard`. The report as first published in step 3 did not render in Power BI (`definition/version.json` said `1.0.0` for parts in the 2.0.0 schemas, and a table column carried `"active": true`, which hid the table's measures); both are corrected in this folder and the report was published again (`publish-report` never overwrites, so the old report was deleted first). With the corrected report, Export To File returned the three pages in one job, the dashboard was built and published, and with a screenshot of its Overview page supplied the comparison ran inside the tool and reported five differences for Overview, all of them true. The other two pages have no dashboard page (the metric views of this model have date dimensions only) and are reported as not compared. See "Screenshot comparison, run on 2026-12-09" in [the Dashboard Creator page](../../../../../docs/powerbi/tool-95-dashboard-creator.md). Run it from the repository root, with `packaging/` on the Python path. Each `<NAME>` is a placeholder you fill in; none is stored in this folder.

| Placeholder | Meaning |
|---|---|
| `<CAPACITY_DISPLAY_NAME>` | The Power BI capacity the owner names. It must be visible to the service principal |
| `<WAREHOUSE_ID>` | The Databricks SQL warehouse of the source tables and the views |
| `<PROFILE>` | The Databricks CLI profile to sign in with |
| `<CATALOG>` and `<SCRATCH_SCHEMA>` | The scratch schema of the source tables and the views |
| `<WORKSPACE_ID>` and `<DATASET_ID>` | Filled in from `out/published.json` after step 1 (the file `publish-powerbi --out` writes) |
| `<REPORT_ID>` | Filled in from `out/report.json` after step 3 |

The service principal is passed as the three `KASAL_SECRET_*` environment variables, set in the shell for the session. Never type them into a file or onto a command line that is kept.

**Step 0. Source tables** (once): build the four tables in `<CATALOG>.<SCRATCH_SCHEMA>` with the names that `publish-powerbi` reads, `src_` plus the Power Query table name. Run a copy of `source_tables.sql` with the schema and the table names changed, on `<WAREHOUSE_ID>`.

**Step 1. Create the workspace, publish the model, refresh it and check it.** The workspace is created only with `--create-workspace` and only with a name that starts with `kasal_benchmark`. If the workspace already exists, pass `--workspace-id <WORKSPACE_ID>` instead, and nothing about the workspace changes.

```bash
export PYTHONPATH=packaging
src/backend/.venv/bin/python -m kasal.sdk.benchmark publish-powerbi src/backend/tests/benchmark/models/example_sales \
  --name kasal_benchmark_example_sales \
  --workspace-name kasal_benchmark --create-workspace --capacity-name "<CAPACITY_DISPLAY_NAME>" \
  --source-schema <CATALOG>.<SCRATCH_SCHEMA> --table-prefix src_ \
  --warehouse-id <WAREHOUSE_ID> --profile <PROFILE> --out out/published.json
```

**Step 2. Kasal: config, generate, deploy, check, and reconciliation against Power BI, then record the result.** The `kasal` command is the one the SDK package installs.

```bash
kasal validate
kasal run config benchmark benchmark_check --out out --results results \
  --var benchmark_model=example_sales \
  --var workspace_id=<WORKSPACE_ID> --var dataset_id=<DATASET_ID> \
  --var catalog=<CATALOG> --var schema_name=<SCRATCH_SCHEMA> --var warehouse_id=<WAREHOUSE_ID>
export PYTHONPATH=packaging
src/backend/.venv/bin/python -m kasal.sdk.benchmark record out --model example_sales \
  --generate-run benchmark --reconcile-run benchmark --check-run benchmark_check \
  --inventory src/backend/tests/benchmark/models/example_sales/inventory.json \
  --results results
```

Open point, not fixed here: the template has no `benchmark_deploy` run, which the "Live run without Power BI" steps above name, so the reference comparison (`compare-reference`) cannot run from the template as it is. The reconciliation against Power BI is the `benchmark` run, which needs no such run.

**Step 3. Publish the report on the published model.** It is bound to the model id in `out/published.json`, so no id is typed by hand.

```bash
export PYTHONPATH=packaging
src/backend/.venv/bin/python -m kasal.sdk.benchmark publish-report src/backend/tests/benchmark/models/example_sales/report \
  --name kasal_benchmark_example_sales_report \
  --published out/published.json --out out/report.json
```

**Step 4. Build the Lakeview dashboard from the report and compare the screenshots.** The dashboard run maps the report's visuals to the metric views of step 2's `benchmark` run, so run step 2 first. Its flow stops twice for approval. The screenshot comparison is off in the template: turn it on for the Databricks Dashboard Creator tool (`screenshot_comparison: true`) and pass `lakeview_page_images_json` as a file of your own (`{page display name: base64 PNG}`). No documented API renders a Lakeview page, so those images come from screenshots you take of the built dashboard. Without them every page is reported as not compared. The comparison therefore takes two runs: the first builds the dashboard, the second (with the images) compares. An export job takes minutes.

```bash
kasal run dashboard --out out \
  --var workspace_id=<WORKSPACE_ID> --var report_id=<REPORT_ID> --var dataset_id=<DATASET_ID> \
  --var catalog=<CATALOG> --var schema_name=<SCRATCH_SCHEMA> --var warehouse_id=<WAREHOUSE_ID>
```

Step 4 is the one step here the SDK template does not express in full: the screenshot options are set on the tool, not on the command line.

See [the benchmark page](../../../../../docs/powerbi/benchmark.md).
