# Power BI migration benchmark

How to measure what Kasal translates from Power BI to metric views, on public models, and how to read and gate the result. For contributors who change the translator and for anyone who wants a number behind a quality claim.

- [Before you begin](#before-you-begin)
- [What is measured](#what-is-measured)
- [Benchmark models](#benchmark-models)
- [Run it offline](#run-it-offline)
- [Run it with the LLM translation on](#run-it-with-the-llm-translation-on)
- [Run it live](#run-it-live)
- [Read a result](#read-a-result)
- [Gate a result against the previous one](#gate-a-result-against-the-previous-one)
- [Current numbers](#current-numbers)
- [Verification status](#verification-status)
- [Related](#related)

## Before you begin

- **Offline run:** a checkout of the repository and the backend environment (`cd src/backend && uv sync --frozen`). No workspace, no Power BI, no credential.
- **Run with the LLM translation on:** the same, and a Databricks CLI profile for a workspace that serves the translation model. No Power BI and no warehouse.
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
results/2026-12-07_667a70a1d/
├── example_sales.json
├── synthetic_retail.json
└── summary.md
```

The folder name is `<date>_<commit>`. `-dirty` means a tracked file differed from that commit when the run was made. To run one model, or to write somewhere else, name them:

```bash
.venv/bin/python -m tests.benchmark.offline example_sales --results /tmp/benchmark-results
```

An offline run stores nothing in the local database and sends nothing anywhere.

The unit tests run the same thing on every pull request: `tests/unit/services/tools/test_ucmv_benchmark_offline.py` fails when a model loses a translation against the newest committed deterministic result. A result folder that names a model endpoint, or that was compared with Power BI, is never taken for it. When your change gains or deliberately loses a translation, run the command above and commit the new result folder with the change. Keep one result folder per day.

## Run it with the LLM translation on

This is the generator as the pipeline normally runs it: the rules translate what they can, and the measures they leave are sent to a model endpoint. The model definition is still read from files, so nothing is deployed and nothing is compared with Power BI. The run goes through `kasal run`, in-process, and signs in to Databricks with a CLI profile for the model calls.

1. Create a project folder outside the repository, with the example crews:

    ```bash
    kasal init /tmp/kasal-bench-llm/project
    cd /tmp/kasal-bench-llm/project
    ```

    From a checkout without the package installed, `kasal` is a script that puts `<repo>/packaging` on `sys.path` and calls `kasal.cli.main(sys.argv[1:])` under `if __name__ == "__main__":`, run with `<repo>/src/backend/.venv/bin/python`.

2. Copy each model definition to where a `config` run would have left it, and its inventory beside the settings file:

    ```bash
    MODELS=<repo>/src/backend/tests/benchmark/models
    for model in example_sales synthetic_retail; do
      mkdir -p out/config/$model models/$model
      cp $MODELS/$model/{measures,mquery,relationships}.json out/config/$model/
      cp $MODELS/$model/config.json out/config/$model/pipeline_config.json
      cp $MODELS/$model/inventory.json models/$model/
    done
    ```

3. Replace `kasal.yml` with this one. It names no Power BI model and no credential, so the generator stays in its JSON input mode:

    ```yaml
    version: 1
    server:
      url: ""
      data_dir: .kasal
    databricks:
      profile: DEFAULT
      auth: profile
    secrets:
      scope: unused
      keys: {}
    variables:
      catalog: main
      schema_name: kasal_benchmark
    models:
      - name: example_sales
        variables:
          benchmark_inventory: models/example_sales/inventory.json
      - name: synthetic_retail
        variables:
          benchmark_inventory: models/synthetic_retail/inventory.json
    output_dir: out
    runs:
      # Never run here. It is named so that `benchmark` can read out/config/<model>/.
      config:
        definition: crews/crew_ucmv_pipeline_config_generator.json
      benchmark:
        definition: crews/crew_uc_metric_view_generator.json
        timeout_minutes: 40
        tool_configs:
          UC Metric View Generator:
            measures_json: ${output:config/measures.json}
            mquery_json: ${output:config/mquery.json}
            relationships_json: ${output:config/relationships.json}
            config_json: ${output:config/pipeline_config.json}
            use_llm_fallback: true
            result_as_answer: true
            catalog: ${var:catalog}
            schema_name: ${var:schema_name}
            # The example crew file carries placeholders for a Power BI model: cleared.
            workspace_id: ""
            dataset_id: ""
            tenant_id: ""
            client_id: ""
            client_secret: ""
    ```

4. Run it and record the result:

    ```bash
    kasal validate benchmark
    kasal run benchmark --results <results folder> \
      --compare-to <repo>/src/backend/tests/benchmark/results/<newest folder>
    ```

    The command prints one line per model, the path of `summary.md` and what the gate said. The same records can be built afterwards from the run folders, one model at a time:

    ```bash
    python -m kasal.sdk.benchmark record out --model example_sales \
      --generate-run benchmark \
      --inventory models/example_sales/inventory.json \
      --llm-endpoint databricks-claude-sonnet-4-5 \
      --results <results folder>
    ```

The committed results of such runs are in `src/backend/tests/benchmark/results_llm/`, apart from the deterministic ones. They are labelled "offline model definition, LLM translation on (`<endpoint>`), not deployed, not reconciled". The endpoint is the one the run is set to use (`llm_model`, else the generator's default, `databricks-claude-sonnet-4-5`). A model whose measures the rules all translate or all place elsewhere asks the endpoint nothing, and its result still names it.

A model's answer can differ from one run to the next. The gate treats a result with an endpoint like any other, and adds a note when the two results it compares were not translated by the same thing.

If a run fails, read `.kasal/logs/crew.log` and `.kasal/logs/llm.log` in the project folder. The in-process run keeps its database in `.kasal/` and does not touch the developer database `src/backend/app.db`.

## Run it live

A live run is three runs of a `kasal.yml` project for each model: propose the config, generate the views with the comparison switched on (the generator deploys them to the scratch schema and compares every measure with Power BI), then check that every measure of the deployed views executes. The `kasal init` template has the last two as `benchmark` and `benchmark_check`.

1. Create the source tables of the model: run its `source_tables.sql` on your warehouse.
2. Publish a Power BI semantic model built from the model's definition, and note its workspace id and dataset id.
3. Create a project with `kasal init`, and set in `kasal.yml` the secret scope, `workspace_id`, `dataset_id`, `report_id`, `catalog`, a scratch `schema_name` and `warehouse_id`.
4. Run the three runs, record the result and gate it:

    ```bash
    kasal run config benchmark benchmark_check \
      --var benchmark_model=example_sales \
      --var benchmark_inventory=<repo>/src/backend/tests/benchmark/models/example_sales/inventory.json \
      --results <results folder> \
      --compare-to <a result folder of an earlier run> \
      --margin 2
    ```

    The command writes `<results folder>/<date>_<commit>/example_sales.json` and `summary.md`, prints the summary's path, prints each regression to standard error and exits with code 1 when the gate fails. `--compare-to` and `--margin` are optional. For the rules of the three flags, see [benchmark flags](../headless-reference.md#benchmark-flags).

The `benchmark` run of the template sets `max_reconciliation_cycles: 1`, which records the first translation. A higher value lets the generator correct measures that disagree, which is what a migration does, but makes two runs harder to compare.

With a model list (`models:` in `kasal.yml`), each run writes to `out/<run>/<model>/`, the command records one result per model, and `benchmark_model` is not needed. Give each model its `benchmark_inventory` under its `variables`.

To build a record from run folders without running anything, use `python -m kasal.sdk.benchmark record out --model <name> --generate-run benchmark --reconcile-run benchmark --check-run benchmark_check --results <results folder>`.

## Read a result

One record, shortened:

```json
{
  "schema_version": 1,
  "model": "example_sales",
  "date": "2026-12-07",
  "kasal_commit": "667a70a1d",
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
  "run_time_seconds": 0.66,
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

`class` comes from the model's `inventory.json`. `llm_endpoint` is `null` when the generator's LLM fallback was off. `label` says what kind of run it was:

| `run_kind` | `llm_endpoint` | `label` |
|---|---|---|
| `offline` | `null` | offline, deterministic translation only, not reconciled |
| `offline` | An endpoint | offline model definition, LLM translation on (`<endpoint>`), not deployed, not reconciled |
| `live` | Either | live: deployed, checked and compared with Power BI |

`kasal_commit` is the commit of the checkout that ran, with `-dirty` when a tracked file differed from it, or `v<version>` for an installed package.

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

The last two need both results to be compared with Power BI. A previous result that was compared and a new one that was not also fails, because an offline result cannot show that the numbers still agree. A model with no previous result is noted and does not fail. Two results that were not translated by the same thing (the rules alone, or a model endpoint) are compared by the same rules, and a note says so.

`kasal run … benchmark --compare-to <previous result folder>` runs the same gate when its runs have returned.

In CI, the workflow `.github/workflows/benchmark.yml` runs the offline benchmark and this gate on demand (**Actions** > **Power BI migration benchmark** > **Run workflow**). Its live job runs the three runs above with the three flags.

## Current numbers

Results of 2026-12-07 from the model definition files. None says that an expression is correct: no view was created and nothing was compared with Power BI.

- **Deterministic:** the rule-based translator alone, no LLM endpoint. Label: "offline, deterministic translation only, not reconciled".
- **LLM on:** the generator with `use_llm_fallback: true` and its default model, through `kasal run` in-process. Label: "offline model definition, LLM translation on (databricks-claude-sonnet-4-5), not deployed, not reconciled".
- **Before:** Kasal commit `667a70a1d`.
- **After:** commit `f333d08a2` with the changes described below not yet committed (`f333d08a2-dirty`).

| Model | Measures in scope | Deterministic, before | Deterministic, after | LLM on, before | LLM on, after | Compared | At or above 90 % | Run time, LLM on, after |
|---|---|---|---|---|---|---|---|---|
| `example_sales` | 9 | 6 | 7 | 6 | 7 | n/a | n/a | 19.1 s |
| `synthetic_retail` | 34 | 12 | 17 | 14 | 22 | n/a | n/a | 44.6 s |

The run time with the LLM on is the whole crew run (the agent's own model calls included), not only the translation. The deterministic runs take under a second.

By class, translated of in scope, `synthetic_retail`:

| Class | Deterministic, before | Deterministic, after | LLM on, before | LLM on, after |
|---|---|---|---|---|
| `aggregate` | 8 of 8 | 8 of 8 | 8 of 8 | 8 of 8 |
| `arithmetic` | 3 of 4 | 3 of 4 | 4 of 4 | 4 of 4 |
| `calculate_filter` | 1 of 6 | 4 of 6 | 1 of 6 | 6 of 6 |
| `context_removal` | 0 of 2 | 0 of 2 | 0 of 2 | 0 of 2 |
| `time_intelligence` | 0 of 5 | 2 of 5 | 0 of 5 | 2 of 5 |
| `switch` | 0 of 3 | 0 of 3 | 0 of 3 | 1 of 3 |
| `iterator` | 0 of 1 | 0 of 1 | 1 of 1 | 1 of 1 |
| `cross_fact` | 0 of 2 | 0 of 2 | 0 of 2 | 0 of 2 |
| `renamed_column` | 0 of 1 | 0 of 1 | 0 of 1 | 0 of 1 |
| `display` | 0 of 2 (expected: display measures are not data) | 0 of 2 | 0 of 2 | 0 of 2 |

`example_sales`: `aggregate` 3 of 3 and `arithmetic` 3 of 3 in all four; `time_intelligence` 0 of 2 before and 1 of 2 after (both ways); `cross_fact` 0 of 1 in all four.

What changed between before and after:

- **A measure the rules cannot translate validly reaches the LLM.** Before, the measure-arithmetic step took `CALCULATE([Sales Amount], <filter>)` and left `CALCULATE(MEASURE(sales_amount), ...)` as its SQL. The check for silently wrong SQL removed it, but only on the finished view, after the LLM step, so the endpoint was never asked. Now the checks run on each step's SQL, and a rejected measure is sent to the endpoint with the finding. In `synthetic_retail` the endpoint is now asked for 13 measures of the `Sales` view (before: 5).
- **A filtered measure of the view is a rule.** `Online Sales` and `Store Sales` (`CALCULATE([Sales Amount], Sales[channel] ...)`) are translated without the LLM, and `Online Sales %` by measure arithmetic over them.
- **Prior year works on a calendar joined from the relationships.** `Sales PY`, `Sales YoY %` and `Net Revenue PY` get their window (`offset: -1 year` over `date_month`). Before, the window needed the calendar join to be declared in the pipeline config (`join_key_map`), which the benchmark models do not have.
- **A decimal is not a join alias.** The writer read `0.9` in `source.sales_amount * 0.9` as a column of an undeclared join `0` and left the measure out. `Channel Weighted Sales` (translated by the LLM in both runs) is now written.
- **By the LLM, after:** `Bike Sales` (a filter on the joined `product` dimension) and `Large Order Sales` (a filter on `quantity` and `channel`), next to `Sales per Customer`, `Discounted Sales` and `Channel Weighted Sales`.
- **Declined by the LLM, and still open:** `Sales All Channels` and `Share of All Products` (removing a filter needs a window measure over the whole dimension, which the translation step cannot return), `Sales YTD`, `Net Revenue YTD`, `Sales Previous Month` and `Sales Rolling 3 Months` (time intelligence is translated only in a run that compares with Power BI), `Selected Metric`, `Margin Band` and `Margin Colour` (display logic). An answer that kept a removed filter, or dropped the period function, would be rejected by the checks.

Assumptions under which the newly translated expressions equal Power BI (none was checked against Power BI):

- A filtered aggregate (`Online Sales`, `Store Sales`, `Bike Sales`, `Large Order Sales`, and `Online Sales %` through them): the report does not itself filter or group by the filtered column. There Power BI shows the filtered value in every row, the view only in the matching one.
- `Large Order Sales` filters on `quantity`, a column the Power Query aggregates. The view reads the source table, so the expression is equal only when the source table has the grain of the Power BI table. That holds for the benchmark's source tables.
- A prior-year measure: the query groups by the window's month dimension and by no other time dimension.

A second run with the LLM on gave the same counts and the same translated measures.

The result files, with the reason for every untranslated measure, are in `src/backend/tests/benchmark/results/` (deterministic) and `src/backend/tests/benchmark/results_llm/` (LLM on): `2026-12-07_667a70a1d/` before, `2026-12-07_f333d08a2-dirty/` after.

## Verification status

- **Verified:** the offline run of both models, the result files above, the record builder, the gate and the command line, `kasal run --results --compare-to --margin` included. They are covered by unit tests that need no network.
- **Measured on one workspace:** the translation with the LLM fallback on, through `kasal run` in-process on the model definition files, with the endpoint `databricks-claude-sonnet-4-5` (two runs before and two after the changes of 2026-12-07, same counts within each pair). The steps under [Run it with the LLM translation on](#run-it-with-the-llm-translation-on) are the ones that were executed.
- **Not verified:** a live run. No benchmark model was deployed to a workspace, checked or compared with Power BI, and no Power BI model was built from the definitions. The `benchmark` and `benchmark_check` runs of the template pass `kasal validate`; with the comparison switched on they, the `source_tables.sql` files and the live job of the CI workflow have not been executed.
- **Not measured yet:** Microsoft's sample reports, RLS roles (they are in each model's `roles.json` and no run reads them), and whether any translated expression returns the numbers Power BI returns.

## Related

- [Power BI to metric views without the UI](./03-migration-without-the-ui.md): the runs a live benchmark is made of
- [Tool 86 - UC metric view generator](./tool-86-uc-metric-view-generator.md): the JSON input mode and the answer the record is built from
- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md): the `check` mode
- [From generated to production-ready](./ucmv-production-readiness.md): verification and reconciliation in a migration

Back to the [Power BI integration hub](./README.md).
