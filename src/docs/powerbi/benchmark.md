# Power BI migration benchmark

How to measure what Kasal translates from Power BI to metric views, on public models, and how to read and gate the result. For contributors who change the translator and for anyone who wants a number behind a quality claim.

- [Before you begin](#before-you-begin)
- [What is measured](#what-is-measured)
- [Benchmark models](#benchmark-models)
- [Run it offline](#run-it-offline)
- [Run it with the LLM translation on](#run-it-with-the-llm-translation-on)
- [Run it live](#run-it-live)
- [What the setting changes](#what-the-setting-changes)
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

One record per model per run. It counts Power BI measures, never column sums or helper measures the generator adds. Every number comes in two scopes: **business measures** (the headline, read first) and **all measures**.

A business measure is a measure whose class is not `display`, `display_layer` or `selected_value`. `display_layer` is the metric view generator's name for the display class, and the inventories of customer models use it. A `display` measure builds text for the page (`FORMAT`, `CONCATENATE`, a text literal, a colour name, a dynamic title), and a `selected_value` measure reads a slicer (`SELECTEDVALUE`). Neither is a number a metric view can hold, so they cannot be translated as a number and would make the comparable figure look worse than the model is. A measure of unknown class counts as a business measure. The list is one constant, `NON_BUSINESS_CLASSES`, in `packaging/kasal/sdk/benchmark/record.py`.

| Number | Meaning | Offline |
|---|---|---|
| Business measures in scope | The business measures of the model | Yes |
| Business translated, business share | Business measures that are in a generated metric view, and that count as a share of the business measures in scope | Yes |
| Measures in scope | All Power BI measures of the model, display and slicer readers included | Yes |
| Translated | All measures that are in a generated metric view | Yes |
| Translated exact, translated with a stated difference, translated approximated | Of the translated measures: those the view says agree with Power BI by construction; those whose view states how it differs (a rank over all data, a what-if value fixed at a number, a window correct only at its grain); and those that are an approximation, the closest form the view can hold (`approximation` on the measure; generator option `approximations`, see [Tool 86](./tool-86-uc-metric-view-generator.md)). The three never overlap (an approximation that also states a difference counts as approximated) and add up to translated. Fields `translated_exact`, `translated_with_stated_difference`, `translated_approximated`, each also as `business_*`. `null` in a result written before the fields existed: unknown, not exact; such a result has no approximation | Yes |
| Approximated at or above the bar | Approximated measures that agree with Power BI at the bar (`approximated_at_or_above_bar`): which approximations hold | Not available |
| Untranslated, by reason | Measures that are in no view, with the generator's reason | Yes |
| Compared | Translated measures that were compared with Power BI, cell by cell | Not available |
| Cells compared, cells matching | The cells of those measures (one cell is one measure in one period for one dimension value) | Not available |
| At or above the 90 % bar | Compared measures of which at least 90 % of the cells agree with Power BI. Both scopes | Not available |
| Share at the bar | Measures at or above the bar, as a share of the measures in scope. Both scopes | Not available |
| Measures by class | Per class: whether it is a business class, and how many measures of it are in scope, translated and at the bar, so a reader can apply a cut of their own | Yes |
| Run time | How long the run took | Yes |

A stated difference is not a failure: it is the view's own statement that the measure can differ from Power BI in one named way. The gate names a measure that moves from exact to stated difference between two results as a note, not as a regression.

An approximation is a translation, but not Power BI's measure: read the business translated figure as exact + stated difference + approximated, and the first two as what the view holds exactly. A gap that becomes an approximation raises translated and nothing else. A measure that moves from exact to approximated is a regression (rule `exact_became_approximated`): an approximation never replaces an exact translation.

A number the run did not produce is `null` in the file and `n/a` in the summary. It is never zero and never an estimate. The business figures are computed from the measures of the record each time it is read, so a result written before they existed shows the same figures as one written now.

**Translated is not correct.** An offline run says that a measure has a metric-view expression. Only a live run says whether its numbers agree with Power BI.

## Benchmark models

The models are in `src/backend/tests/benchmark/models/`, one folder each, in the JSON input format of the [metric view generator](./tool-86-uc-metric-view-generator.md) (`measures.json`, `mquery.json`, `relationships.json`, `config.json`). Each folder has a `README.md` with the model's origin and license and an `inventory.json` with the class of every measure.

| Model | Origin | License | Measures |
|---|---|---|---|
| `example_sales` | Synthetic sales model on the Databricks sample data `samples.tpch`, ported from a migration kit's example model | Repository license | 9 |
| `synthetic_retail` | Synthetic, designed for this benchmark to cover DAX variety: time intelligence, `CALCULATE` filters, `SWITCH`, iterators, two facts, a calculation group, RLS roles | Repository license | 34 |
| `sales_returns_sample` | Microsoft's public sample "Sales & Returns Sample v201912" (Power BI), definition only: measures, relationships, table and column names. Commit `5b70f421`, retrieved 2026-12-08 | MIT (`LICENSE` of `microsoft/powerbi-desktop-samples`, copyright kept in the README) | 58 |
| `regional_sales_sample` | Microsoft's public sample "Regional Sales Sample" (Power BI, a CRM pipeline), definition only. Same commit and licence | MIT, as above | 15 |

The two Microsoft samples are the first public Microsoft models of the benchmark. Their `.pbix` files were read with `pbixray` (in a scratch environment outside the repository), and only the measures, relationships and names were kept; the sample data, the Power Query sources and the report pages are not in the repository. Each folder's README gives the source, the licence and what was changed. Neither sample has a Power BI model built from it, so neither has a live run or a comparison with Power BI (see [Verification status](#verification-status)).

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
    for model in example_sales synthetic_retail sales_returns_sample regional_sales_sample; do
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
      - name: sales_returns_sample
        variables:
          benchmark_inventory: models/sales_returns_sample/inventory.json
      - name: regional_sales_sample
        variables:
          benchmark_inventory: models/regional_sales_sample/inventory.json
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

A live run is three runs of a `kasal.yml` project for each model: propose the config, generate the views with the comparison switched on (the generator deploys them to the scratch schema and compares every measure with Power BI), then deploy the generated views to the scratch schema, then check that every measure of the deployed views executes. The `kasal init` template has the last three as `benchmark`, `benchmark_deploy` and `benchmark_check`. `benchmark_deploy` creates the generated views for real in the scratch schema (`dry_run: false`), so that `benchmark_check` and `compare-reference` read them; it needs `warehouse_id`.

1. Create the source tables of the model: run its `source_tables.sql` on your warehouse.
2. Publish a Power BI semantic model built from the model's definition, and note its workspace id and dataset id.
3. Create a project with `kasal init`, and set in `kasal.yml` the secret scope, `workspace_id`, `dataset_id`, `report_id`, `catalog`, a scratch `schema_name` and `warehouse_id`.
4. Run the three runs, record the result and gate it:

    ```bash
    kasal run config benchmark benchmark_deploy benchmark_check \
      --var benchmark_model=example_sales \
      --var benchmark_inventory=<repo>/src/backend/tests/benchmark/models/example_sales/inventory.json \
      --results <results folder> \
      --compare-to <a result folder of an earlier run> \
      --margin 2
    ```

    The command writes `<results folder>/<date>_<commit>/example_sales.json` and `summary.md`, prints the summary's path, prints each regression to standard error and exits with code 1 when the gate fails. `--compare-to` and `--margin` are optional. For the rules of the three flags, see [benchmark flags](../headless-reference.md#benchmark-flags).

The `benchmark` run of the template sets `max_reconciliation_cycles: 1`, which records the first translation. A higher value lets the generator correct measures that disagree, which is what a migration does, but makes two runs harder to compare. What a cycle does, when the loop stops and what the result fields mean are in [The reconciliation loop](./tool-86-uc-metric-view-generator.md#the-reconciliation-loop-comparing-with-power-bi).

With a model list (`models:` in `kasal.yml`), each run writes to `out/<run>/<model>/`, the command records one result per model, and `benchmark_model` is not needed. Give each model its `benchmark_inventory` under its `variables`.

To build a record from run folders without running anything, use `python -m kasal.sdk.benchmark record out --model <name> --generate-run benchmark --reconcile-run benchmark --deploy-run benchmark_deploy --check-run benchmark_check --results <results folder>`.

## What the setting changes

Results with and without the source layer (`read_from_source_layer`), and with different `multi_fact_views` settings, are not comparable. Read mode changes the source each view reads, so the same measure can translate, or agree with Power BI, differently; `multi_fact_views: conformed` adds views and so changes the translated count. The gate does not know this: it compares by model name and rules, not by these settings.

- Record the setting with the result. The record has no field for it, so put it in the model name (`--var benchmark_model=example_sales-source-layer`) or in a note beside the result folder. A new name is a new model to the gate, which then notes that there is no previous result and does not fail. Keep the name when you compare.
- Run the same setting for both sides of a comparison. Read mode in the `benchmark` run needs the reviewed copy of the pipeline config described in [settings that decide the result](./03-migration-without-the-ui.md#settings-that-decide-the-result-the-source-layer).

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
  "business_measures_in_scope": 9,
  "business_translated": 6,
  "business_share_translated": 66.7,
  "business_measures_at_or_above_bar": null,
  "business_share_at_bar": null,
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
  "by_class": {
    "aggregate": {"business": true, "in_scope": 3, "translated": 3, "at_or_above_bar": null},
    "arithmetic": {"business": true, "in_scope": 3, "translated": 2, "at_or_above_bar": null},
    "cross_fact": {"business": true, "in_scope": 1, "translated": 0, "at_or_above_bar": null},
    "time_intelligence": {"business": true, "in_scope": 2, "translated": 1, "at_or_above_bar": null}
  },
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

**Reading the two scopes.** Read the business figures first: `business_measures_in_scope`, `business_translated` and `business_share_translated` (and `business_share_at_bar` once a comparison ran). They leave out the `display` and `selected_value` measures, which a metric view cannot hold as a number, so they are the figure to compare between models and between runs of different models. Quote the all-measures figures (`measures_in_scope`, `translated`, `share_at_bar`) next to them, because the gate judges those and a reader who wants the whole model needs them. `by_class` lists every class with its `business` flag, so a reader can apply a different cut; a measure of unknown class is counted as business. A business figure is never a substitute for the verdicts: a measure leaves the business scope only by its class, and the gate names any measure whose class changed between two results.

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

### Why the numbers differ

Each number counts a different unit, so they are not expected to agree. The figures below are from one customer model's run of 2026-12-14 (its summary and record file, kept outside the repository), and from that run's cycle-1 generator output, where the generator's own counts are quoted.

| Number and where it is | What one unit is | Why it differs from the others |
|---|---|---|
| **470** measures in scope (`measures_in_scope`) | One distinct Power BI measure the generator was given (`measures_with_dax`) | The base of every record figure. `scope.csv` has the same 470 `measure` rows |
| **420** business in scope (`business_measures_in_scope`) | The 470 less the 50 `display_layer` measures | Only the business figures leave out the display class; the all-measures figure keeps them |
| **97** translated (`translated`, `business_translated`) | A measure in a generated view's YAML, or taken out or not deployed (`not_deployed`, counted as translated) | 373 are `not_translated`; 10 of the 97 are `not_deployed` |
| **12** compared (`compared`) | A translated measure whose comparison answer gives a share (`matched` + `below_bar`) | 75 translated measures have no comparison (their view's comparison failed or holds no result, `not_compared`); 10 did not deploy |
| **2** at the bar (`measures_at_or_above_bar`) | A compared measure with at least 90 % of its cells agreeing (`matched`) | The 10 others are `below_bar`, all at 0 % (structural) |
| **38** `total_measures`, **24** `measures_at_100`, **63.16 %** (the generator's `cycles` and `reconciliation.overall`, cycle 1) | One (view, measure) entry of the comparison, generator-made column sums included | 26 of the 38 entries are column sums (`source` `rule` or `carried_forward`) with no Power BI measure of that name. 22 of the 24 at 100 % are these. The 12 that are Power BI measures are the 12 compared above, and 2 of them match |
| **411** translated of **514** business (the generator's `report.md`, Executive Summary) | A row of `resolved_measures_by_table`, column sums included | 92 of its Power BI rows sit on tables whose view was never emitted, so the record does not count them as translated. The 514 uses the generator's own scope (556 in scope less 42 UI artifacts) |
| **670** rows (`review.csv`, before the fix below) | One (view, measure) pair of a view's YAML, one untranslatable listing per table, or one removed-on-deploy entry | See the review-list breakdown below |

**The review list.** After the fix described in the next paragraph, the same cycle-1 run has 667 rows: 140 column sums (`kind` `column_sum`), 108 display rows (`scope` `display`), 378 in-scope measure rows (one per Power BI measure), and 41 `counted_elsewhere` rows. A `counted_elsewhere` row is a repeat: the same measure is listed on another table, and it counts once. Of the 41, 15 existed before the fix (untranslatable listings of measures translated on another table, or removed on deploy), 23 are a measure no view holds that a second table also lists (a prior-year measure on the calendar and on its fact), and 3 are repeated listings of one measure on one table. The earlier 670 rows had 407 in-scope measure rows: those 26 repeats, and 3 more duplicates in one view (`not_deployed` next to `removed_on_deploy`), which the fix removed. 19 measure rows name a view measure whose spelling matches no Power BI measure (a snake_case view name for a Power BI measure whose name has spaces or a `%`); they count as in scope, and 462 of the 470 measures have a row.

**What was a bug and is fixed.** (1) The `display_layer` class was counted as business, so the business denominator was 470 instead of 420 (23.1 % instead of 20.6 % for the same 97). (2) The review list counted a measure listed untranslated on two tables twice, and listed a measure taken out on deploy both as `not_deployed` and as `removed_on_deploy` in one view. (3) The untranslatable list repeated identical entries (the same measure, table and reason, listed four times in the cycle-1 run); the list is now de-duplicated where it is built, so new runs do not repeat them. The results already written keep their entries.

**What is not changed, by design.** A measure taken out on deploy is `translated` in the record and not in the review list's in-scope translated count. The generator's "translated" counts placement rows, not measures in a view. A cycle's `total_measures` counts view entries, not Power BI measures; use the record for the Power BI figures.

### How cells are compared against reference SQL

A cell empty on both sides (NULL, or no row, in the reference and in the view) is neither compared nor matching. A group with a value on one side only is a difference. A measure with no compared cell is "not compared", never "matched". The comparison uses a relative tolerance of 1e-6 and an absolute tolerance of 1e-9; both are written into the answer. Measures that could not be checked (no view holds them, or the view was not deployed) are listed with the reason.

`publish-powerbi` deletes the model it created if a later step fails; if that delete fails, the error names the model id.

The per-measure `stated_difference` of a result is the text the measure states (`null` when it is exact). A result written before this field existed has no such key: its `translated_exact` and `translated_with_stated_difference` are `null`, and the summary shows `n/a`, because the run cannot say whether its translated measures are exact.

## Gate a result against the previous one

Compare two result folders:

```bash
python -m kasal.sdk.benchmark compare <new result folder> <previous result folder>
```

The command exits 1 and names each regression when, for a model:

- the number of untranslated measures rose;
- a measure that was in a metric view is in none now;
- a measure that was exact is an approximation now;
- the share at the bar fell by more than the margin (2 points; change it with `--margin`);
- a measure that matched Power BI no longer does.

The last two need both results to be compared with Power BI. A previous result that was compared and a new one that was not also fails, because an offline result cannot show that the numbers still agree. A model with no previous result is noted and does not fail. Two results that were not translated by the same thing (the rules alone, or a model endpoint) are compared by the same rules, and a note says so.

`kasal run … benchmark --compare-to <previous result folder>` runs the same gate when its runs have returned.

In CI, the workflow `.github/workflows/benchmark.yml` runs the offline benchmark and this gate on demand (**Actions** > **Power BI migration benchmark** > **Run workflow**). Its live job runs the three runs above with the three flags.

## Current numbers

### 2026-12-10: approximations (`approximations: label`, the default)

Measured on the four models with Kasal's option `approximations` at its default, offline (no folder committed). Business measures: exact / stated difference / approximated, and business translated.

| Model | Rules only | Business translated, rules only | LLM on (`databricks-claude-sonnet-4-5`) | Business translated, LLM on |
|---|---|---|---|---|
| `example_sales` | 7 / 2 / 0 | 9 | 7 / 2 / 0 | 9 |
| `synthetic_retail` | 19 / 3 / 0 | 22 | 23 / 3 / 0 | 26 |
| `sales_returns_sample` | 16 / 4 / 3 | 23 | 16 / 4 / 3 | 23 |
| `regional_sales_sample` | 6 / 0 / 0 | 6 | 10 / 0 / 0 | 10 |

Exact + stated difference is what it was with the option off (rules only: 9, 22, 20, 6); business translated rose only through approximations. The three approximations of `sales_returns_sample`, in both runs: `WIF Units Returned_1` (`ALLSELECTED('Calendar'[Date])` read as `ALL`, the window over `Date_month`), and, through it, `WIF Adjusted Sales` and `Profit Difference`. In the LLM run the approximation round offered the rank measures (`Store Top N`, `StoreR Top N`, `Product Top N`, `ProductR Top N`); every answer used a SQL window function (`OVER`) and was refused by the guard. An earlier LLM run, before `reads_untranslated`, placed `WIF Adjusted Units Returned` and `WIF Adjusted Net Sales` with the what-if value read as 0; they are no longer offered. None of the approximations has been compared with Power BI.

### 2026-12-08: all four models

The numbers in this section were measured in the morning of 2026-12-08 at Kasal commit `08f8e05c2`, before the translator changes of that day. Neither folder is kept (one folder per day): the deterministic run is replaced by `results/2026-12-08_786492b3f/` and the LLM run by `results_llm/2026-12-08_c9833a06c/`, both below. Nothing is compared with Power BI in either, so the "Compared" column is `n/a` throughout.

| Model | Measures in scope | Deterministic: translated | Deterministic: untranslated | LLM on: translated | LLM on: untranslated | Run time, LLM on |
|---|---|---|---|---|---|---|
| `example_sales` | 9 | 7 | 2 | 7 | 2 | 19.2 s |
| `synthetic_retail` | 34 | 17 | 17 | 22 | 12 | 46.7 s |
| `sales_returns_sample` | 58 | 6 | 52 | 6 | 52 | 94.8 s |
| `regional_sales_sample` | 15 | 3 | 12 | 12 | 3 | 36 s |

**Translated is not correct.** The translated column counts measures whose translation is wrong. For the regional sample, all three rule translations and six of its twelve LLM translations are wrong or unverified (see [What the regional sample exposed](#what-the-regional-sample-exposed)). The six deterministic translations of `sales_returns_sample` read as correct against its DAX, but no run has checked them against Power BI.

By class, translated of in scope:

| Class | `sales_returns_sample`, deterministic | `sales_returns_sample`, LLM on | `regional_sales_sample`, deterministic | `regional_sales_sample`, LLM on |
|---|---|---|---|---|
| `aggregate` | - | - | 0 of 1 | 1 of 1 |
| `arithmetic` | 2 of 20 | 2 of 20 | 1 of 5 | 4 of 5 |
| `calculate_filter` | 4 of 4 | 4 of 4 | 0 of 3 | 3 of 3 |
| `context_removal` | 0 of 4 | 0 of 4 | - | - |
| `display` | 0 of 10 (expected) | 0 of 10 | 0 of 1 (expected) | 0 of 1 |
| `iterator` | - | - | 2 of 4 | 4 of 4 |
| `rank` | 0 of 4 | 0 of 4 | - | - |
| `selected_value` | 0 of 1 | 0 of 1 | 0 of 1 | 0 of 1 |
| `time_intelligence` | 0 of 4 | 0 of 4 | - | - |
| `what_if` | 0 of 11 | 0 of 11 | - | - |

The six deterministic translations of `sales_returns_sample` are `Net Sales`, `Units Sold`, `Returns`, `Units Returned` (each a `CALCULATE` filter on `Sales[Status]`), `Return Rate` and `WIF Price per Unit`. The LLM added nothing to them. Its time-intelligence declines say that the prior-period logic is off in this run, which is the same rule as above: a time-intelligence measure is translated only in a run that compares it with Power BI.

Why the untranslated measures of `sales_returns_sample` are untranslated (deterministic run, 52 measures):

| Pattern in the DAX | Count | Measures |
|---|---|---|
| `CALCULATE` with `PREVIOUSMONTH('Calendar'[Date])` | 4 | Net Sales PM, Units Sold PM, Returns PM, Units Returned PM |
| `CALCULATE` with `ALLSELECTED('Calendar'[Date])` | 2 | WIF Units Returned_1, WIF Units Returned_2 |
| `SELECTEDVALUE` on a table the sample has and this model does not (`% Return Rate`, a disconnected parameter table) | 1 | % Return Rate Value |
| `CALCULATE([measure], ALL(dimension))` on a measure that is translated | 3 | WIF Sales, Total Return Rate, WIF Same ("Cannot resolve", the reference resolver does not apply `ALL` to a translated measure) |
| The same on a measure that is untranslated | 2 | WIF Total Forecast, WIF Total Profit |
| `DIVIDE` or `IF` over measures, one of them untranslated | 9 | the `Variance %` and `Profit Difference` measures, WIF Units Returned Average, WIF Adjusted Units Returned, WIF Adjusted Net Sales, WIF Profit Difference |
| Arithmetic or `IF` over measures, `RANKX` in `SWITCH(TRUE())` | 4 | Product Top N, Store Top N, ProductR Top N, StoreR Top N |
| Arithmetic or `IF` over measures, no pattern | 20 | the `Top 3` and `Other` splits, Last 2 Months, Returns Variance, WIF Units Returned, WIF Units Returned Difference, WIF Profit, WIF Adjusted Sales, WIF Forecast, and the three `Association`/tooltip display measures |
| `FORMAT` (display-only) | 7 | the seven `Indicator`, `Label` and `Lift Label` measures |

Most of the arithmetic rows read a measure that is itself untranslated, so one missing pattern (prior month, the what-if chain) takes down the measures built on it. The counts are by the first reason the run gives for each measure.

Why the untranslated measures of `regional_sales_sample` are untranslated (deterministic run, 12 measures): 6 iterator or count patterns with no match (`Revenue Won`, `Revenue Won Average Deal Size` with `AVERAGEX`, `Count of Won`, `Count of Lost` with `COUNTAX(FILTER(KEEPFILTERS(...)))`, `Opportunity Count` with `COUNTAX(table, TRUE())`, `Opportunity Count In Pipeline` with `CALCULATE(COUNT, FILTER)`); 4 arithmetic over measures with no match (`Forecast`, `Forecast %`, `Close %`, `Forecast by Win/Loss Ratio`); 1 `SELECTEDVALUE` on the disconnected `Opportunity Forecast Adjustment` table; 1 display (`Fcst adj slicer alt text`). The LLM translated 9 of these 12 and declined `Forecast %`, `Forecast Adjustment Value` and `Fcst adj slicer alt text`.

### 2026-12-08: `example_sales` live, against reference SQL

A live run of `example_sales` against reference SQL on the source tables (`samples.tpch`), not against Power BI. The views are deployed to a scratch schema and checked, and every cell of the eight translated measures is compared with a plain-SQL reference written from the DAX meaning. Result: `results_live/2026-12-08_944d843de-dirty/`.

| Measures in scope | Translated | Compared | Cells compared | Cells matching | Empty on both sides | At or above 90 % |
|---|---|---|---|---|---|---|
| 9 | 8 | 8 | 634 | 634 | 12 | 8 of 9 (88.9 %) |

Revenue vs Target % is untranslated (cross-fact) and not compared. Net Revenue YTD and Net Revenue PY are compared by month only. Their other grains are limitations, not matches: Net Revenue YTD agrees in value at the total and year grains for this data; Net Revenue PY does not give the prior-year value at the total grain (it returns the prior year of the last month) and is NULL at the year grain. The expected values at those grains are derived by hand from the source data, not run in Power BI. A negative control shows that wrong reference values are detected. A one-order difference in the total count is within the relative tolerance (1e-6), so differences of up to about 7 orders pass at that size.

### What the regional sample exposed

These are defects of the translator that the new model shows. They are reported here and not fixed by the benchmark; the translator is another piece of work.

1. **Silently wrong, deterministic: 3 measures.** `Revenue In Pipeline`, `Revenue Open` and `Rev Goal` are translated to `SUM(source.Value)`. The DAX of the first two is `VAR Revenue = CALCULATE(SUMX(Opportunities, Opportunities[Value]), FILTER(Opportunities, Opportunities[Status] = "Open" ...)) RETURN Revenue + (Revenue * ('Opportunity Forecast Adjustment'[Forecast Adjustment Value] / 100))`. `Rev Goal` (on `Owners`) has the same `VAR` and `CALCULATE(SUMX, FILTER)` shape. The filter and the forecast adjustment are dropped, and the adjustment table is not in the model, so the reference is not reported. The record counts all three as translated. The same shape without the `VAR` (`Revenue Won`) is not translated at all, so the outcome depends on how the DAX is written.
2. **Wrong by the LLM's own answer, LLM on: 5 more.** The `Forecast` and `Forecast by Win/Loss Ratio` measures inherit the wrong values of `Revenue In Pipeline` and `Revenue Open`. The LLM returned `Forecast` as `MEASURE(revenue_won) + MEASURE(revenue_in_pipeline)` with a comment saying that `Revenue Won` was "not in the available list", although it is in the view.
3. **Likely wrong, LLM on: 1 more.** `Revenue Won Average Deal Size` is `AVERAGEX(Opportunities, [Revenue Won])`. The LLM returned `AVG(value) FILTER (WHERE status = 'Won')`, an average over the won rows. By our reading of the DAX, the iterator visits every opportunity and `[Revenue Won]` is the row's value when the row is won and zero otherwise, so the DAX averages over all rows. This is a reading of the semantics, not a check against Power BI.
4. The six LLM translations that read as correct against the DAX: `Revenue Won`, `Count of Won`, `Count of Lost`, `Opportunity Count`, `Opportunity Count In Pipeline` and `Close %`. This is a reading of the DAX, not a check against Power BI.

The `sales_returns_sample` shows the same kind of gap from the other side: `CALCULATE([measure], ALL(...))` over a translated measure reports "Cannot resolve" (3 measures), so these are untranslated even though their parts are translated.

### What is and is not measured for the two Microsoft samples

- **Measured:** the measures in scope, translated or untranslated and why, for each model, with the rule-based translator and with the LLM on, from the definitions alone.
- **Not measured:** whether any translated expression returns the numbers Power BI returns. There is no Power BI model built from either definition, and no source tables for either (the sample data is not in the repository). The `Compared`, `Cells` and `At or above 90 %` columns are `n/a` and must stay so until a live run is made.
- **Not in these samples:** calculation groups and RLS roles. The `roles.json` files are empty.

### 2026-12-09: `sales_returns_sample` live, against reference SQL on synthetic rows

A live run of the Microsoft sample's definition on synthetic rows (the sample's own data is not redistributed): the views deployed to a scratch schema and checked, and the cells of the translated measures compared with plain SQL on the same rows. Not compared with Power BI. Kasal commit `3827534e0`, deterministic (LLM off), with the what-if value 25 and static ranks on. Folder `results_live/2026-12-09_3827534e0/`.

| Scope | In scope | Translated | Exact / stated difference | Compared | Cells compared | Cells matching | At or above 90 % |
|---|---|---|---|---|---|---|---|
| Business | 47 | 33 (70.2 %) | 17 / 16 | | | | 25 (53.2 %) |
| All | 58 | 34 | 18 / 16 | 34 | 869 | 829 | 26 (44.8 %) |

The 26 measures at the bar match every cell, among them the four previous-month windows, the ratio under a removed context, the what-if parameter measure and the four rank measures (each compared at the grain it is stated to be right at). The eight rank-conditional measures (`IF(rank < n, measure, 0)`) did not match: the view gave NULL where the DAX gives 0 (40 cells, all of this kind). That was a defect of the translation and is fixed in the commit after this run (the filtered aggregate is wrapped so that it gives 0) and confirmed by the second run below. The negative control of this run was not made: the workspace sign-in expired before it.

### 2026-12-09: `example_sales` compared with Power BI

The first benchmark result compared with Power BI. The model was published from its definition and rows into a Power BI workspace on a trial capacity (`publish-powerbi`, `publish-report`), the views were generated (LLM off), deployed and checked on the same rows, and each cell of the view was compared with the model's own measure through a DAX query (`compare-powerbi`, spec `models/example_sales/powerbi_reference.yml`; tolerances as for reference SQL). Folder `results_live/2026-12-09_a646eaefc-dirty/` (`-dirty`: the tree held the publish fixes of this run), with the answers of each step under `evidence/`.

| Measure | Cells compared | Matching | Share |
|---|---|---|---|
| Order Count | 81 | 81 | 100 % |
| Gross Revenue | 81 | 81 | 100 % |
| Net Revenue | 81 | 81 | 100 % |
| Avg Order Value | 81 | 81 | 100 % |
| Old Margin % | 81 | 81 | 100 % |
| Discount % | 85 | 81 | 95.3 % |
| Net Revenue YTD | 84 | 80 | 95.2 % |
| Net Revenue PY | 72 | 68 | 94.4 % |
| Total | 646 | 634 | 98.1 % |

Eight of nine measures are translated and all eight are at or above the 90 % bar; `Revenue vs Target %` is cross-fact and not translated. Cells are the total and each month; the to-date and prior-year measures by month only.

The 12 cells that differ are real differences, all in the four months of the calendar after the last order. Power BI evaluates a measure for every calendar month: it carries the year-to-date forward, returns the prior year's month, and gives 1 for `1 - DIVIDE(blank, blank)`. The view has no row for a month in which the fact has no row. A report that shows months without facts will show these values in Power BI and nothing from the view.

Negative control, on an altered copy of the view: net revenue multiplied by 1.001 was reported (the measure and the five built on it fell to 0 %, the two others stayed at 100 %); a change inside the tolerance was not.

### 2026-12-10: `example_sales` with calendar rows, compared with Power BI

The same published model and the same rows (source tables rebuilt from `samples.tpch` with the statements of the 2026-12-09 run, in a scratch schema shown as `main.kasal_bench_a4`; 2,960 orders, 300 customers, 2,557 calendar days, 35 targets). The views were generated at commit `d02d95694` with the generator option `calendar_rows: calendar` (see [Calendar rows](tool-86-uc-metric-view-generator.md#calendar-rows-calendar_rows)), deployed with `CREATE OR REPLACE VIEW ... WITH METRICS` and compared with the model's own measures by the comparison code of `compare-powerbi` (`reference_compare`), spec `models/example_sales/powerbi_reference.yml`, which now lists `Revenue vs Target %` too. The deployer's schema check was not run. Folder `results_live/2026-12-10_d02d95694/`.

| Measure | Cells compared | Matching, option on | Matching, option off |
|---|---|---|---|
| Order Count | 81 | 81 | 81 |
| Gross Revenue | 81 | 81 | 81 |
| Net Revenue | 81 | 81 | 81 |
| Avg Order Value | 81 | 81 | 81 |
| Old Margin % | 81 | 81 | 81 |
| Discount % | 85 | 85 | 81 |
| Net Revenue YTD | 84 | 84 | 80 |
| Net Revenue PY | 72 | 72 | 68 |
| Revenue vs Target % | 81 | 81 | 81 |
| Total | 727 | 727 | 715 |

With the option the four months after the last order have a row: the year-to-date total carries on, the prior year shows 1997's month and `Discount %` is 1, as in Power BI. The base measures are blank there, as in Power BI (a cell blank on both sides is not compared: 36 such cells with the option, 12 without). Without the option the eight measures give the 634 of 646 of 2026-12-09. `Revenue vs Target %` is translated in both runs (the total of `Sales_Targets`, which has no relationship, as a constant column of the source). Import BI's view of this model, compared the same way on 2026-12-09, matched 646 of 650 cells of the eight measures (`Order Count` was 0 where Power BI is blank in the four months) and 81 of 81 of `Revenue vs Target %`. No negative control was run for this record; the one of 2026-12-09 covers the comparison code.

The generator's own reconciliation step compares nothing for this model: it stops for want of a period dimension it recognises, and would next need a second, non-time dimension, which these views do not have. The comparison above therefore runs from the benchmark package, not from the pipeline. Only the total and the month grain are compared: the views of this model have no other dimension.

### 2026-12-09: `sales_returns_sample` live again, after the fix

The same run at Kasal commit `e8edb21f8` (what-if value 25, static ranks on, LLM off). Folder `results_live/2026-12-09_e8edb21f8/`, with the generated YAML and the answers of each step under `evidence/`.

| Scope | In scope | Translated | Exact / stated difference | Compared | Cells compared | Cells matching | At or above 90 % |
|---|---|---|---|---|---|---|---|
| Business | 47 | 33 (70.2 %) | 17 / 16 | | | | 33 (70.2 %) |
| All | 58 | 34 | 18 / 16 | 34 | 869 | 869 | 34 (58.6 %) |

The eight rank-conditional measures now match every cell; the only change in the generated view is the `COALESCE(..., 0)` on them. Negative control, against the same deployed views with a scratch copy of the reference changed: a total multiplied by 1.01, a measure summing the wrong rows and a NULL in place of a 0 were each reported (40 cells in exactly those three measures); a total changed by 1e-7, inside the tolerance, was not. The deployer reports three definition differences on window measures (`wif_sales` and the two helper measures) with status deployed, as in the first run; they were not looked into. Not compared with Power BI.

### 2026-12-09: with the LLM translation on

Run at Kasal commit `447405435`, endpoint `databricks-claude-sonnet-4-5`, default options, about 3.5 minutes, nothing deployed, not compared with Power BI. Folder `results_llm/2026-12-09_447405435/`.

| Model | Business measures | Rules only | With the LLM | Added by the LLM |
|---|---|---|---|---|
| `example_sales` | 9 | 8 | 8 | none |
| `synthetic_retail` | 30 | 21 | 25 | `Sales per Customer`, `Bike Sales`, `Large Order Sales`, `Channel Weighted Sales` |
| `sales_returns_sample` | 47 | 20 | 20 | none |
| `regional_sales_sample` | 13 | 6 | 10 | `Revenue In Pipeline`, `Revenue Open`, `Forecast`, `Forecast by Win/Loss Ratio` |

This is the third run of the day; only the last is kept. The first (commit `e8edb21f8`) gave the same counts, but two of its translations were wrong: `Revenue In Pipeline` filtered on a name that is neither a column of the source nor a dimension of the view and would have failed at deploy, and `Forecast` read it. With `what_if_values` set, a what-if measure also came out as a number nobody supplied. The guards added after it refuse an answer that names an unknown column, that computes a what-if parameter into a number, or that is a bare constant; the model is told the source's columns and sees a what-if parameter as a name. In this run the eight added measures read as correct against the DAX: `Revenue In Pipeline` uses the real `Sales Stage` column and keeps the parameter. Three answers were refused: `Share of All Products` (reads a measure the DAX does not), `WIF Units Returned_1` (the removed filter context was dropped) and `Revenue Won Average Deal Size` (an aggregate inside an aggregate). The LLM declines the rank and what-if chains of `sales_returns_sample`, as the rules do.

Two things are not settled. `Revenue In Pipeline` uses `TRY_CAST` where DAX `VALUE` raises an error on text that is not a number. And none of the eight has been deployed: whether the view of `regional_sales_sample`, with its parameter and the column with a space, is accepted is not verified.

`sales_returns_sample` with the what-if value 25, static ranks on and the LLM (measured, not committed): 34 of 47 business measures, one more than without the LLM (`WIF Adjusted Units Returned`, which reads right). One answer in that run is wrong and counted: `WIF Units Returned Difference` came out as a measure minus itself, because both measures its DAX subtracts are untranslated. The count to trust for that option set is 33 with or without the LLM.

### 2026-12-09: all four models, deterministic only

The deterministic run at Kasal commit `936c49fc9`, with the generator's default options: `results/2026-12-09_936c49fc9/`. Nothing deployed, not compared with Power BI. Business measures leave out the classes `display` and `selected_value`.

| Model | Business measures | Translated | Exact / stated difference | All measures | Translated |
|---|---|---|---|---|---|
| `example_sales` | 9 | 8 (88.9 %) | 6 / 2 | 9 | 8 |
| `synthetic_retail` | 30 | 21 (70 %) | 18 / 3 | 34 | 21 |
| `sales_returns_sample` | 47 | 20 (42.6 %) | 16 / 4 | 58 | 20 |
| `regional_sales_sample` | 13 | 6 (46.2 %) | 6 / 0 | 15 | 7 |

`sales_returns_sample` depends on two options that are off by default. The same commit, the same definition, measured offline with each set (only the default set is in the committed folder; the third set is also the one of the live run above):

| Options | Business translated | Exact / stated difference | All translated |
|---|---|---|---|
| Default | 20 of 47 (42.6 %) | 16 / 4 | 20 of 58 |
| `what_if_values` = `{"% Return Rate": 25}` | 21 of 47 (44.7 %) | 17 / 4 | 22 of 58 |
| The same, and `static_ranks` on | 33 of 47 (70.2 %) | 17 / 16 | 34 of 58 |

The 14 business measures left with every option on are the what-if chain: two roots read `ALLSELECTED('Calendar'[Date])`, which no window of a view expresses, and the others depend on them.

### 2026-12-08: with removed filter context (deterministic only)

The deterministic run at Kasal commit `786492b3f`: `results/2026-12-08_786492b3f/`. `ALL` and `REMOVEFILTERS` over a dimension of the view, and CALCULATE filters that replace the query's filter on a view dimension, are translated to a window with `range: all` over that dimension. Not compared with Power BI.

| Model | Measures in scope | Before | After | Newly translated |
|---|---|---|---|---|
| `example_sales` | 9 | 8 | 8 | none |
| `synthetic_retail` | 34 | 19 | 20 | `Sales All Channels` |
| `sales_returns_sample` | 58 | 18 | 19 | `WIF Sales` |
| `regional_sales_sample` | 15 | 6 | 6 | none |

The window was compared live with hand-written SQL on a small synthetic dataset: grouped by the removed dimension, grouped by another, filtered on the removed dimension, filtered on another, two removed dimensions, a removed dimension on a joined table, and replacing filters (one, two, an IN list) all agree. A ratio over such a measure (share of total), `ALLSELECTED`, and a removal on a measure that already has a window are not translated. A rank over a dimension (`RANKX`) is not expressible: a rank in a measure ranks the rows of the query, not the members of the dimension.

What is left untranslated in `sales_returns_sample` (39), by the reason in the record: depends on an untranslated measure 19, FORMAT text 7, `RANKX` over a dimension 4, `ALLSELECTED` 2, a ratio that is not one aggregate under a removed context 2, a text literal 2, reads a what-if measure that is not translated 2, `SELECTEDVALUE` on the what-if parameter table 1. The parameter table stores no default value, so the what-if measures and what depends on them cannot be fixed at one. Each dependent measure names the measure it stops at.

### 2026-12-08: with the LLM translation on, after the translator changes

Run at Kasal commit `c9833a06c`, endpoint `databricks-claude-sonnet-4-5`, about 3.5 minutes, nothing deployed, not compared with Power BI. Folder `results_llm/2026-12-08_c9833a06c/`.

| Model | Measures in scope | Translated, rules only | Translated, LLM on |
|---|---|---|---|
| `example_sales` | 9 | 8 | 8 |
| `synthetic_retail` | 34 | 19 | 24 |
| `sales_returns_sample` | 58 | 18 | 18 |
| `regional_sales_sample` | 15 | 6 | 6 |
| Total | 116 | 51 | 56 |

The model adds five translations, all in `synthetic_retail`. Three read as correct against the DAX (`Sales per Customer`, `Discounted Sales`, `Channel Weighted Sales`). Of the other two, `Large Order Sales` filters on a column the view exposes as a dimension, so in this run it differed from Power BI when grouped by that column (Power BI keeps the filtered value on every row); later the same day it gets the `range: all` window that removes the difference. `Bike Sales` filters on a column the view does not expose, so no query can group or filter by it and its SQL is correct as it is. This is a reading of the DAX, not a check against Power BI. The model declined 47 measures; one translation was rejected by the guards (`Revenue Won Average Deal Size`, an aggregate inside an aggregate). Eight FORMAT measures are never offered to the model. Of the 103 business measures (scope without the display class), 51 are translated by the rules and 56 with the LLM on (54 %).

### 2026-12-08: with to-date and previous-period measures (deterministic only)

The deterministic run at Kasal commit `e3b0dae22`; its folder is not kept (one folder per day), the numbers are in this table. Year-, quarter- and month-to-date measures and previous-period measures by months are now translated to metric view windows. Nothing was run with the LLM, and nothing in this run is compared with Power BI.

| Model | Measures in scope | Before | After | Newly translated |
|---|---|---|---|---|
| `example_sales` | 9 | 7 translated, 2 untranslated | 8 translated, 1 untranslated | `Net Revenue YTD` |
| `synthetic_retail` | 34 | 17 translated, 17 untranslated | 19 translated, 15 untranslated | `Sales YTD`, `Sales Previous Month` |
| `sales_returns_sample` | 58 | 6 translated, 52 untranslated | 18 translated, 40 untranslated | four `PREVIOUSMONTH` measures and the eight variances and ratios built on them |
| `regional_sales_sample` | 15 | 6 translated, 9 untranslated | 6 translated, 9 untranslated | none |

**What was verified, and what a query must do.** The emitted windows were deployed to a scratch schema and compared with hand-written SQL on a daily fact with gaps. Grouped by month (and by month and a category), year-, quarter- and month-to-date, previous month, previous quarter and prior year all agree; month-to-date also agrees by day. Grouped by quarter or year, a previous-period measure returns a value that is not the DAX value, and a year-to-date grouped by quarter returns the quarter. A filter on the year removes the earlier year, so the first month has no previous value. Each measure's comment states these requirements; a measure that builds on one (a variance) inherits them without repeating them. The expected values at coarse grains are a reading of DAX semantics, not Power BI output.

### 2026-12-08: after the translator fixes (deterministic only)

The deterministic run of the same definitions after the changes that remove the silently wrong translations and cover the filtered aggregates. Its result folder is not kept either (one folder per day); the numbers are in this table. Nothing was run with the LLM and nothing is compared with Power BI, so the "Compared" column is `n/a`. The LLM run of this change has not been made.

| Model | Measures in scope | Deterministic, before | Deterministic, after | Translated, after |
|---|---|---|---|---|
| `example_sales` | 9 | 7 translated, 2 untranslated | 7 translated, 2 untranslated | unchanged |
| `synthetic_retail` | 34 | 17 translated, 17 untranslated | 17 translated, 17 untranslated | unchanged |
| `sales_returns_sample` | 58 | 6 translated, 52 untranslated | 6 translated, 52 untranslated | unchanged; some reasons changed (below) |
| `regional_sales_sample` | 15 | 3 translated, 12 untranslated | 6 translated, 9 untranslated | `Revenue Won`, `Opportunity Count In Pipeline`, `Opportunity Count`, `Count of Won`, `Count of Lost`, `Close %` |

What changed in the regional sample:

- **The three silently wrong translations are withdrawn.** `Revenue In Pipeline` and `Revenue Open` read a table the model does not have (`Opportunity Forecast Adjustment`), and `Rev Goal` was `SUM(source.Value)`. Each is now a gap: the first two with the reason "references table Opportunity Forecast Adjustment, which the model does not have", `Rev Goal` with "No matching pattern".
- **`Revenue Won`, `Count of Won`, `Count of Lost`, `Opportunity Count In Pipeline`** are `CALCULATE(<aggregate>, FILTER(...))` and `COUNTAX(FILTER(KEEPFILTERS(...)), ...)` over the view's own table: `SUM(source.Value) FILTER (WHERE Status = 'Won')` and so on. **`Opportunity Count`** (`COUNTAX(T, TRUE())`) is `COUNT(*)`. **`Close %`** is measure arithmetic over the two counts.
- Still untranslated, and why: `Forecast`, `Forecast %`, `Forecast by Win/Loss Ratio` (they read `Revenue In Pipeline` or `Revenue Open`, which are gaps now); `Forecast Adjustment Value` (`SELECTEDVALUE`, and the foreign table); `Fcst adj slicer alt text` (display, foreign table); `Revenue Won Average Deal Size` (`AVERAGEX` over a measure: see the guard below, not translated by the rules).

What changed in `sales_returns_sample` without a change in its count: the `% Return Rate` measures read a disconnected table and now report it as the reason; the `CALCULATE([measure], ALL(...))` measures report "Untranslatable CALCULATE filter: ALL(...)" in place of "Cannot resolve [...]". `ALL` is still a gap: removing filter context over a dimension is not a row filter of the view, and a metric view measure cannot ignore the query's grouping without a window over that dimension.

The root cause of the silently wrong translations was a search, not a list of patterns: the SUMX matchers looked for `SUMX(T, T[c])` anywhere in the expression. A `VAR` block with `CALCULATE(SUMX(...), FILTER(...))` matched with its filter unread (the filter guard checked for `FILTER(` without the space Power BI writes), and the rest of the expression was dropped.

Assumptions under which the new translations equal Power BI (none was checked against Power BI):

- `COUNTAX` and `COUNTX` count the non-blank values of the column, the same as the SQL `COUNT` over the rows the filter selects; `COUNTAX(T, TRUE())` counts every row of the view.
- `Close %` divides the two counts with a NULL-guarded denominator, not a plain `/`: the emitted expression is `MEASURE(count_of_won)/NULLIF((MEASURE(count_of_won)+MEASURE(count_of_lost)), 0)`. When both counts are zero the denominator is NULL, so the value is NULL (DAX BLANK) instead of a divide-by-zero error. Every division the generator emits is guarded this way (since 85f171a66). The guard matches DAX's blank result for a zero denominator; it is not checked against Power BI.
- `AVERAGEX(T, [Measure])` evaluates the measure per row, so the average is over all rows of `T` with the measure's value for each (zero for a row it does not select), not over the selected rows. The rules do not translate it; the guard rejects any answer for it, including an LLM's.

### 2026-12-07: the first two models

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
- **Verified:** a live run of `example_sales` against reference SQL on the source tables (deploy, check, comparison), with a negative control: 8 of 9 measures translated and compared, 634 of 634 compared cells match, 12 are empty on both sides. Result: `results_live/2026-12-08_944d843de-dirty/`.

- **Verified:** the Databricks side of `example_sales` on a sample of the source rows: generate, deploy and check of the views passed, and 240 of 240 cells of three measures agree with plain SQL on the same rows. This is not a Power BI comparison.

- **Verified:** `example_sales` against Power BI. The model and a report were published into a Power BI workspace on a trial capacity, and 634 of 646 cells of the eight translated measures agree with the model's own measures; the 12 others are the months without facts described above. The negative control was caught. Result: `results_live/2026-12-09_a646eaefc-dirty/`. A first attempt on 2026-12-08 was refused by the service (`Model (or item) count exceed the maximum limit`): the target workspace held 1,055 items and Fabric caps a workspace at 1,000.

- **Verified:** `example_sales` against Power BI with `calendar_rows: calendar`: 727 of 727 cells of the nine measures agree, `Revenue vs Target %` included; 715 of 727 without the option. Result: `results_live/2026-12-10_d02d95694/`.

- **Not verified for `example_sales`:** grains other than the total and the month; the published report on screen; the generator's own reconciliation step (it compares nothing for this model); the live job of the CI workflow; `publish-powerbi --create-workspace`.

- **Verified:** a live run of `sales_returns_sample` on synthetic rows against reference SQL: generate, deploy and check of 36 view measures passed; 869 of 869 compared cells match (`results_live/2026-12-09_e8edb21f8/`). The first run of that day matched 829 of 869 (`results_live/2026-12-09_3827534e0/`): the 40 that differed were the NULL-for-0 defect of the eight rank-conditional measures, fixed in between. The negative control was run: three deliberately wrong references were each reported as differing, and a change inside the tolerance was not. This is not a comparison with Power BI, and not the sample's own data.

- **Not verified:** `sales_returns_sample` against Power BI (no model is published from this definition); `regional_sales_sample` (never deployed); any deploy of a translation the LLM made.

## Related

- [Power BI to metric views without the UI](./03-migration-without-the-ui.md): the runs a live benchmark is made of
- [Tool 86 - UC metric view generator](./tool-86-uc-metric-view-generator.md): the JSON input mode and the answer the record is built from
- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md): the `check` mode
- [From generated to production-ready](./ucmv-production-readiness.md): verification and reconciliation in a migration

Back to the [Power BI integration hub](./README.md).
