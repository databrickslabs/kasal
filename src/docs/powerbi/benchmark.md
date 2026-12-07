# Power BI migration benchmark

How to measure what Kasal translates from Power BI to metric views, on public models, and how to read and gate the result. For contributors who change the translator and for anyone who wants a number behind a quality claim.

- [Before you begin](#before-you-begin)
- [What is measured](#what-is-measured)
- [Benchmark models](#benchmark-models)
- [Run it offline](#run-it-offline)
- [Run it live](#run-it-live)
- [Read a result](#read-a-result)
- [Gate a result against the previous one](#gate-a-result-against-the-previous-one)
- [Current numbers](#current-numbers)
- [Verification status](#verification-status)
- [Related](#related)

## Before you begin

- **Offline run:** a checkout of the repository and the backend environment (`cd src/backend && uv sync --frozen`). No workspace, no Power BI, no credential.
- **Live run:** a Databricks workspace with a SQL warehouse and a scratch schema, a published Power BI semantic model for each benchmark model, and a `kasal.yml` project as in [Power BI to metric views without the UI](./03-migration-without-the-ui.md).

## What is measured

One record per model per run. It counts Power BI measures, never column sums or helper measures the generator adds:

| Number | Meaning | Offline |
|---|---|---|
| Measures in scope | The Power BI measures of the model | Yes |
| Translated | Measures that are in a generated metric view | Yes |
| Untranslated, by reason | Measures that are in no view, with the generator's reason | Yes |
| Compared | Translated measures that were compared with Power BI, cell by cell | Not available |
| Cells compared, cells matching | The cells of those measures (one cell is one measure in one period for one dimension value) | Not available |
| At or above the 90 % bar | Compared measures of which at least 90 % of the cells agree with Power BI | Not available |
| Run time | How long the run took | Yes |

A number the run did not produce is `null` in the file and `n/a` in the summary. It is never zero and never an estimate.

**Translated is not correct.** An offline run says that a measure has a metric-view expression. Only a live run says whether its numbers agree with Power BI.

## Benchmark models

The models are in `src/backend/tests/benchmark/models/`, one folder each, in the JSON input format of the [metric view generator](./tool-86-uc-metric-view-generator.md) (`measures.json`, `mquery.json`, `relationships.json`, `config.json`). Each folder has a `README.md` with the model's origin and license and an `inventory.json` with the class of every measure.

| Model | Origin | License | Measures |
|---|---|---|---|
| `example_sales` | Synthetic sales model on the Databricks sample data `samples.tpch`, ported from a migration kit's example model | Repository license | 9 |
| `synthetic_retail` | Synthetic, designed for this benchmark to cover DAX variety: time intelligence, `CALCULATE` filters, `SWITCH`, iterators, two facts, a calculation group, RLS roles | Repository license | 34 |

No Microsoft sample report is included yet. Microsoft publishes its samples as binary `.pbix` files, and the tools to read one were not available when the benchmark was set up. The README of `synthetic_retail` says how to add one.

## Run it offline

Run every model through the generator with the LLM fallback off, from `src/backend`:

```bash
.venv/bin/python -m tests.benchmark.offline
```

It writes one folder per run to `src/backend/tests/benchmark/results/`:

```text
results/2026-12-07_628253f38-dirty/
├── example_sales.json
├── synthetic_retail.json
└── summary.md
```

The folder name is `<date>_<commit>`. `-dirty` means a tracked file differed from that commit when the run was made. To run one model, or to write somewhere else, name them:

```bash
.venv/bin/python -m tests.benchmark.offline example_sales --results /tmp/benchmark-results
```

An offline run stores nothing in the local database and sends nothing anywhere.

The unit tests run the same thing on every pull request: `tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when a model loses a translation against the newest committed result. When your change gains or deliberately loses one, run the command above and commit the new result folder with the change. Keep one result folder per day.

## Run it live

A live run is three runs of a `kasal.yml` project for each model: propose the config, generate the views with the comparison switched on (the generator deploys them to the scratch schema and compares every measure with Power BI), then check that every measure of the deployed views executes.

1. Create the source tables of the model: run its `source_tables.sql` on your warehouse.
2. Publish a Power BI semantic model built from the model's definition, and note its workspace id and dataset id.
3. Add the two benchmark runs to the `runs:` of your `kasal.yml`:

    ```yaml
    benchmark:
      definition: crews/crew_uc_metric_view_generator.json
      timeout_minutes: 240
      tool_configs:
        UC Metric View Generator:
          config_json: ${output:config/pipeline_config.json}
          workspace_id: ${var:workspace_id}
          dataset_id: ${var:dataset_id}
          catalog: ${var:catalog}
          schema_name: ${var:schema_name}
          warehouse_id: ${var:warehouse_id}
          enable_reconciliation: true
          max_reconciliation_cycles: 1
          tenant_id: ${secret:tenant_id}
          client_id: ${secret:client_id}
          client_secret: ${secret:client_secret}
    benchmark_check:
      definition: crews/crew_metric_view_deployer.json
      timeout_minutes: 60
      tool_configs:
        Metric View Deployer:
          yaml_specs_json: ${output:benchmark/metric_views.json}
          catalog: ${var:catalog}
          schema_name: ${var:schema_name}
          warehouse_id: ${var:warehouse_id}
          mode: check
    ```

4. Run them, then record the result:

    ```bash
    kasal run config benchmark benchmark_check
    python -m kasal.sdk.benchmark record out --model example_sales \
      --generate-run benchmark --reconcile-run benchmark --check-run benchmark_check \
      --inventory <repo>/src/backend/tests/benchmark/models/example_sales/inventory.json \
      --llm-endpoint <the endpoint that translated the DAX> \
      --results <results folder>
    ```

`max_reconciliation_cycles: 1` records the first translation. A higher value lets the generator correct measures that disagree, which is what a migration does, but makes two runs harder to compare.

With a model list (`models:` in `kasal.yml`), each run writes to `out/<run>/<model>/`; `record` finds that folder by the model's name.

## Read a result

One record, shortened:

```json
{
  "schema_version": 1,
  "model": "example_sales",
  "date": "2026-12-07",
  "kasal_commit": "628253f38-dirty",
  "llm_endpoint": null,
  "run_kind": "offline",
  "label": "offline, deterministic translation only, not reconciled",
  "bar_pct": 90.0,
  "measures_in_scope": 9,
  "translated": 6,
  "untranslated": 3,
  "untranslated_by_reason": {
    "cross-fact: its columns span the tables Fact_Sales, Sales_Targets": 1
  },
  "compared": null,
  "cells_compared": null,
  "cells_matching": null,
  "measures_at_or_above_bar": null,
  "share_at_bar": null,
  "run_time_seconds": 0.88,
  "measures": [
    {
      "name": "Avg Order Value",
      "class": "arithmetic",
      "verdict": "not_compared",
      "match_share": null,
      "reason": "not compared with Power BI"
    }
  ]
}
```

Each measure has one verdict:

| Verdict | Meaning | Counted as |
|---|---|---|
| `matched` | Compared, and at least `bar_pct` percent of its cells agree with Power BI | Translated, compared, at the bar |
| `below_bar` | Compared, and fewer cells agree | Translated, compared |
| `not_compared` | In a metric view, not compared: an offline run, a Power BI query that timed out, or no counterpart in the mapping | Translated |
| `check_failed` | In a deployed view, and the statement that reads it fails | Translated |
| `not_deployed` | Its view did not deploy, or the measure was taken out so that the view could deploy | Translated |
| `not_translated` | In no metric view; `reason` says why | Untranslated |

`share_at_bar` is the measures at or above the bar divided by the measures in scope, in percent. It is taken over the measures in scope, not over the compared ones, so that a run that compares fewer measures does not look better.

`class` comes from the model's `inventory.json`. `llm_endpoint` is `null` when no model translated anything.

The numbers come from these fields of the tools' answers:

| Record field | Tool answer | Field |
|---|---|---|
| `measures_in_scope` | Metric view generator | `measures_with_dax` |
| `translated` | Metric view generator | `resolved_measures_by_table`, and the measure is in the view's definition in `yaml` |
| `untranslated_by_reason`, `reason` | Metric view generator | `untranslatable_items[].skip_reason`, else `limitations.measure_allocation` |
| `not_deployed` | Metric view deployer, or the generator's own deploy | `deployment_results.<table>.status`, or the last of `cycles`: `deploy_failures`, `deploy_healed` |
| `check_failed` | Metric view deployer, mode `check` | `results.<table>.per_measure.<measure>.status` |
| `compared`, the cells, `match_share` | Reconciliation | `views.<view>.measures.<measure>`: `pct_aligned`, `cells_total`, `cells_aligned` |
| `run_time_seconds` | The run record | `completed_at` minus `started_at`, added up over the runs |

The generator's own totals (`stats` and the summary of its migration report) are not used. They count column sums and leave out measures that were placed on no table, so they can report full coverage for a model with untranslated measures.

## Gate a result against the previous one

Compare two result folders:

```bash
python -m kasal.sdk.benchmark compare <new result folder> <previous result folder>
```

The command exits 1 and names each regression when, for a model:

- the number of untranslated measures rose;
- a measure that was in a metric view is in none now;
- the share at the bar fell by more than the margin (2 points; change it with `--margin`);
- a measure that matched Power BI no longer does.

The last two need both results to be compared with Power BI. A previous result that was compared and a new one that was not also fails, because an offline result cannot show that the numbers still agree. A model with no previous result is noted and does not fail.

In CI, the workflow `.github/workflows/benchmark.yml` runs the offline benchmark and this gate on demand (**Actions** > **Power BI migration benchmark** > **Run workflow**).

## Current numbers

**Offline, deterministic translation only, not reconciled.** Date 2026-12-07, Kasal commit `628253f38-dirty`, no LLM endpoint. These numbers say how many measures the rule-based translator gives an expression to. They do not say that an expression is correct, and they are lower than a run with the LLM fallback, which is how the pipeline normally runs.

| Model | Measures in scope | Translated | Untranslated | Compared | Cells compared | Cells matching | At or above 90 % |
|---|---|---|---|---|---|---|---|
| `example_sales` | 9 | 6 | 3 | n/a | n/a | n/a | n/a |
| `synthetic_retail` | 34 | 12 | 22 | n/a | n/a | n/a | n/a |

By class, translated of in scope:

| Class | `example_sales` | `synthetic_retail` |
|---|---|---|
| `aggregate` | 3 of 3 | 8 of 8 |
| `arithmetic` | 3 of 3 | 3 of 4 |
| `calculate_filter` | None in the model | 1 of 6 |
| `context_removal` | None in the model | 0 of 2 |
| `time_intelligence` | 0 of 2 | 0 of 5 |
| `switch` | None in the model | 0 of 3 |
| `iterator` | None in the model | 0 of 1 |
| `cross_fact` | 0 of 1 | 0 of 2 |
| `renamed_column` | None in the model | 0 of 1 |
| `display` | None in the model | 0 of 2 (expected: display measures are not data) |

The result files, with the reason for every untranslated measure, are in `src/backend/tests/benchmark/results/2026-12-07_628253f38-dirty/`.

## Verification status

- **Verified:** the offline run of both models, the result files above, the record builder, the gate and the command line. They are covered by unit tests that need no network.
- **Not verified:** a live run. No benchmark model was deployed to a workspace, checked or compared with Power BI, and no Power BI model was built from the definitions. The `benchmark` and `benchmark_check` blocks above, the `source_tables.sql` files and the live job of the CI workflow were written from the tools' interfaces and have not been executed.
- **Not measured yet:** translation with the LLM fallback, Microsoft's sample reports, RLS roles (they are in each model's `roles.json` and no run reads them).

## Related

- [Power BI to metric views without the UI](./03-migration-without-the-ui.md): the runs a live benchmark is made of
- [Tool 86 - UC metric view generator](./tool-86-uc-metric-view-generator.md): the JSON input mode and the answer the record is built from
- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md): the `check` mode
- [From generated to production-ready](./ucmv-production-readiness.md): verification and reconciliation in a migration

Back to the [Power BI integration hub](./README.md).
