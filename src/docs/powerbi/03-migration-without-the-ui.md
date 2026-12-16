# Power BI to metric views without the UI

How to migrate a Power BI semantic model to Unity Catalog Metric Views, and its report to an AI/BI dashboard, from a terminal with `kasal run`: three runs, linked by files you can review and keep in git, and a dashboard built by the same command once the views are deployed. For engineers who want the migration as a repeatable job rather than a canvas session.

- [At a glance](#at-a-glance)
- [Before you begin](#before-you-begin)
- [Create the project](#create-the-project)
- [Store the Power BI credentials](#store-the-power-bi-credentials)
- [Propose the pipeline config](#propose-the-pipeline-config)
- [Review the pipeline config](#review-the-pipeline-config)
- [Settings that decide the result: the source layer](#settings-that-decide-the-result-the-source-layer)
- [Generate the metric views](#generate-the-metric-views)
- [Deploy the metric views](#deploy-the-metric-views)
- [Build the dashboard in the same command](#build-the-dashboard-in-the-same-command)
- [Run the whole pipeline as one flow](#run-the-whole-pipeline-as-one-flow)
- [Migrate many models with one command](#migrate-many-models-with-one-command)
- [Use another Power BI sign-in](#use-another-power-bi-sign-in)
- [Keep the project in git](#keep-the-project-in-git)
- [Related](#related)

## At a glance

Three runs, each a crew with one tool. Each run writes its result to its own folder under `out/`, and the next run reads it from there:

```mermaid
flowchart LR
    PBI[("Power BI<br/>semantic model")] --> C["kasal run config<br/>Tool 90"]
    C -->|"out/config/<br/>pipeline_config.json<br/>measures.json, mquery.json<br/>and four more"| G["kasal run generate<br/>Tool 86"]
    C -.->|"copy"| RV{{"You review and edit<br/>pipeline_config.reviewed.json"}}
    RV -.->|"read as your own file"| G
    G -->|"out/generate/<br/>metric_views.json"| D["kasal run deploy<br/>Tool 88, dry run"]
    G --> F["out/generate/<br/>metric_views/*.yml<br/>sql/*.sql"]
    D -->|"dry_run: false"| UC[("Unity Catalog<br/>metric views")]
    D -->|"dry_run: false, dashboard: true<br/>out/deploy/deployed_views.json"| DB["dashboard_report → dashboard_mapping<br/>→ dashboard_publish<br/>Tools 78, 94, 95"]
    DB --> AIBI[("AI/BI dashboard<br/>and coverage.md")]
```

The runs of the scaffold are:

| Run | Crew file | Tool | Reads | Writes |
|---|---|---|---|---|
| `config` | `crew_ucmv_pipeline_config_generator.json` | Pipeline Config Generator (90) | The Power BI model | `out/config/pipeline_config.json`, and the model as it was read: `measures.json`, `mquery.json`, `relationships.json`, `visual_usage_index.json`, `implicit_column_measures.json`, `report_scope.json` |
| `generate` | `crew_uc_metric_view_generator.json` | UC Metric View Generator (86) | The seven files of `config`, each as `${output:config/<file>}` | `out/generate/metric_views/*.yml`, `out/generate/sql/*.sql`, `out/generate/metric_views.json` |
| `deploy` | `crew_metric_view_deployer.json` | Metric View Deployer (88) | `${output:generate/metric_views.json}` | `out/deploy/result.json`, and after a real deploy `out/deploy/deployed_views.json` |
| `dashboard_report` | `crew_pbi_report_references.json` | Power BI Report References Tool (78) | The report | `out/dashboard_report/report_references.json` |
| `dashboard_mapping` | `crew_pbi_visual_ucmv_mapper.json` | PBI Visual-UCMV Mapper (94) | `${output:dashboard_report/report_references.json}`, `${output:deploy/deployed_views.json}` | `out/dashboard_mapping/visual_mappings.json` |
| `dashboard_publish` | `crew_databricks_dashboard_creator.json` | Databricks Dashboard Creator (95) | `${output:dashboard_mapping/visual_mappings.json}` | `out/dashboard_publish/dashboard.json`, `out/dashboard_publish/coverage.md` |
| `pipeline` | `flow_ucmv_full_pipeline.json` | Tools 90, 86, 91 and 92 in one flow of four crews | The Power BI model | `out/pipeline/…` |
| `dashboard` | `flow_pbi_to_dashboard_pipeline.json` | Tools 78, 94 and 95 in one flow of three crews, with two approval gates | The report, and the metric views of the latest `generate` or `pipeline` run | `out/dashboard/…` |

The three `dashboard_*` runs are not named on the command line: they follow a real deploy by themselves (see [build the dashboard in the same command](#build-the-dashboard-in-the-same-command)).

## Before you begin

Set these up before the first run. Each one is needed by a step below.

1. **Python 3.11 with the `kasal` package** in a virtual environment. See [installing Kasal with pip](../PIP_PACKAGE.md#install).
2. **A Databricks CLI profile on this machine**, signed in to the workspace that will run the crews and create the metric views. Create it once:

   ```bash
   databricks auth login --host https://<workspace-host> --profile <profile>
   ```

   The profile name is `databricks.profile` in `kasal.yml`. The scaffold sets it to `DEFAULT`; if you use another name, set it there. Without a profile that loads, every run exits with code 2 and the message `Databricks profile '<name>' could not be loaded`.
3. **Two Power BI service principals.** One is a member of the report's workspace and reads the semantic model. The other may call the Power BI admin scanner. Both must be granted before the first `kasal run config`; the grants and the tenant settings they depend on are in [authentication and service principal setup](./01-authentication-setup.md).
4. **The ids** of the Power BI workspace, the semantic model (dataset) and the report. They are in the report's URL, `/groups/<workspace-id>/reports/<report-id>`; the dataset id is under the report's settings.
5. **A target catalog and schema** in Unity Catalog, and the id of a SQL warehouse. The warehouse is needed only for the real deploy (see [deploy the metric views](#deploy-the-metric-views)).
6. **A place for the five secrets** (see [store the Power BI credentials](#store-the-power-bi-credentials)): a Databricks secret scope you can write to and read from, or the same values as `KASAL_SECRET_<NAME>` environment variables. The environment variable for a name is the name upper-cased, with each character that is not a letter or digit replaced by `_`: `client_secret` is `KASAL_SECRET_CLIENT_SECRET`, `admin_client_id` is `KASAL_SECRET_ADMIN_CLIENT_ID`.

## Create the project

Scaffold the project and set your values:

```bash
kasal init pbi-migration
cd pbi-migration
```

In `kasal.yml`, set the ids and the target under `variables`. The values shown are the placeholders the scaffold ships with:

```yaml
variables:
  workspace_id: 00000000-0000-0000-0000-000000000001
  dataset_id: 00000000-0000-0000-0000-000000000002
  report_id: 00000000-0000-0000-0000-000000000003
  catalog: main
  schema_name: example_schema
  warehouse_id: ""
```

The three ids are examples. `kasal validate` prints a warning for each one a run uses until you replace it; the warning does not stop a run.

## Store the Power BI credentials

The scaffold names five secrets under `secrets.keys` and expects them in the scope `powerbi`:

| Name in `kasal.yml` | Key in the scope | What it is |
|---|---|---|
| `tenant_id` | `tenant-id` | The Microsoft Entra tenant id |
| `client_id` | `client-id` | Application id of the service principal that reads the model |
| `client_secret` | `client-secret` | Its client secret (the secret's value, not its id) |
| `admin_client_id` | `admin-client-id` | Application id of the service principal for the admin scanner |
| `admin_client_secret` | `admin-client-secret` | Its client secret |

The scope is `powerbi`, the name `secrets.scope` in `kasal.yml`. Run these from your terminal, with `<profile>` replaced by the profile of step 2 above. The two secrets whose values you must not type into a command are prompted for; the ids are passed with `--string-value`:

```bash
databricks secrets create-scope powerbi --profile <profile>
databricks secrets put-secret powerbi client-secret --profile <profile>         # prompts for the value
databricks secrets put-secret powerbi admin-client-secret --profile <profile>   # prompts for the value
databricks secrets put-secret powerbi tenant-id --string-value <tenant-id> --profile <profile>
databricks secrets put-secret powerbi client-id --string-value <client-id> --profile <profile>
databricks secrets put-secret powerbi admin-client-id --string-value <admin-client-id> --profile <profile>
```

Then check that every key of the table above can be read:

```bash
kasal validate --check-secrets
```

A key that cannot be read is named in the output with its scope, and the command exits with code 2. Successful output ends with `OK:` and exit code 0. `--check-secrets` signs in to Databricks, so run it where the profile of step 2 works.

## Propose the pipeline config

Run the first step:

```bash
kasal run config
```

The crew calls the Pipeline Config Generator, which reads the model's measures, relationships and table sources from Power BI and proposes a pipeline config. The run writes `out/config/pipeline_config.json`, and beside it what the tool read from the model:

| File | Content | Option of the generator it feeds |
|---|---|---|
| `out/config/measures.json` | Every measure with its DAX | `measures_json` |
| `out/config/mquery.json` | The query behind each table | `mquery_json` |
| `out/config/relationships.json` | The model's relationships | `relationships_json` |
| `out/config/visual_usage_index.json` | Where each measure is drawn in the report | `visual_usage_index` |
| `out/config/implicit_column_measures.json` | Columns a visual aggregates without a measure | `implicit_column_measures` |
| `out/config/report_scope.json` | The report-scope draft | `report_scope` |

The tool retries a Power BI call that times out or loses its connection. When a call still fails, the run does not end as if the model had been read whole:

| What happened | What you see | What to do |
|---|---|---|
| The relationships, or every source of the measures, could not be read | `config: FAILED`, the tool's error names the call that failed, exit code 1. Nothing is written besides `result.json` and the traces | Run `kasal run config` again. If it fails the same way, check the non-admin credential's access to the dataset |
| No table source (Power Query) could be read by any of the three ways the tool tries: a **degraded** extraction | `config: FAILED`, the message says `table_sources missing`, exit code 1. `pipeline_config.json` and the six files are not written; `out/config/result.json` lists them under `withheld` and the reasons under `tool_warnings` | Read the `warning:` lines, fix the access they name (the admin credential, or a Fabric-enabled workspace), and run `kasal run config` again |
| The model's definition (TMDL) kept failing after the tool asked again (throttled, a server error, an operation that failed or timed out) | The same as above, with `model_definition missing`: the config would have no calculated columns, fiscal calendars or measure descriptions | Run `kasal run config` again. A workspace that is not Fabric-enabled gives a warning instead, since a rerun would not change it |
| Something optional was not available, for example no report was found for the dataset | One `warning: config: …` line per warning on standard error; the run is `COMPLETED` and the exit code stays 0 | Read the warning and decide whether the result is what you want |

In the first two cases `kasal run config generate` stops before `generate`, and `kasal run generate` on its own is refused after a degraded `config` run, so `generate` never builds on a partly read model. For the rule, see [warnings and a partial read](../headless-reference.md#warnings-and-a-partial-read).

The scaffold sets `result_as_answer: true` for this run, so the run's result is the tool's answer as it is, and the six files are written from it. That is also what lets the command read the tool's warnings. A file is written also when its content is empty (a model without a report has no visual usage), so the `generate` run always finds it. The scaffold gives the run 30 minutes. For what the tool reads and which service principal each call uses, see [tool 90 - pipeline config generator](./tool-90-pipeline-config-generator.md).

### What the exit code means

Every `kasal run` ends with one code. Check it in a script with `echo $?` or `|| exit 1`:

| Exit | Meaning | What happened | What to do |
|---|---|---|---|
| `0` | Every named run succeeded | Files are in `out/<run>/` | Read `result.json` for the numbers and any `warning:` lines |
| `1` | A run was started (or tried to start) and did not succeed | The status is `FAILED`, `NOT_STARTED` (for example a secret key that cannot be read), `TIMED_OUT` or similar. The runs after it were not started | Read the message and `out/<run>/result.json`; the table in [troubleshooting](../headless-runs.md#troubleshoot-a-run) maps the common texts. Run again after the fix |
| `2` | Nothing was started or changed | The file is invalid, a finding blocks the run, the Databricks profile does not load, or the run is `REFUSED` | Read the `<run>: …` lines printed above the `kasal: N problem(s)` line. Nothing was written, so fix the finding and run again |
| `130` | Interrupted (Ctrl-C) | The run was asked to stop on the server first | Check the server's run history before you run again |

Two runs that look alike can differ in code. `kasal validate --check-secrets` reports an unreadable secret with exit 2; `kasal run config` reports the same key as `NOT_STARTED` with exit 1, because the run did start resolving it. Both mean the same fix: store the key, or set `KASAL_SECRET_<NAME>`.

To see every message, add `--verbose`. Its output can contain credentials, so do not paste it into a shared log.

## Review the pipeline config

Most keys of the proposed config are extracted; a few depend on knowledge that is not in Power BI, and those decide how many measures translate. For which keys to check and in what order, see the [UCMV pipeline config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md) and [phase 3 of the migration guide](./ucmv-migration-guide.md#phase-3-human-review).

Do not edit the file inside `out/config/`. `pipeline_config.json` is written again by every `kasal run config`, so an edit there is lost with the next one. Copy the file to one of your own, edit the copy, and read it in the `generate` run instead of the output. A file of your own is never removed, also when it lies in the output folder:

```bash
cp out/config/pipeline_config.json pipeline_config.reviewed.json
```

In `kasal.yml`, under `runs:`, replace the existing `config_json` line of the `generate` run. Do not add a second `config_json` key: `kasal validate` does not report a duplicate key, and the last one in the file is the one used.

```yaml
runs:
  benchmark:
    tool_configs:
      UC Metric View Generator:
        config_json: ${file:pipeline_config.reviewed.json}   # was ${output:config/pipeline_config.json}

  # Optional: the loop also builds the layer during generate and compares it with Power BI (slower).
  generate:
    tool_configs:
      UC Metric View Generator:
        config_json: ${file:pipeline_config.reviewed.json}
        enable_reconciliation: true
        warehouse_id: ${var:warehouse_id}
```

Commit the reviewed file: it is the input the metric views were generated from. To skip the review, leave `config_json: ${output:config/pipeline_config.json}` as the scaffold has it.

## Settings that decide the result: the source layer

Three keys of the pipeline config change what the metric views read. Of the scaffold's runs only `pipeline` sets two of them (`read_from_source_layer: true`, `multi_fact_views: conformed`, see *The pipeline run* below); `generate` and `benchmark` read the `config` run's file as it is, so there every view reads the warehouse tables directly until you point them at a reviewed copy.

| Key | Default | Values | Effect |
|---|---|---|---|
| `read_from_source_layer` | `false` | `true` or `false` | Read mode. Each Power BI table gets a *source-layer view* in the target catalog and schema, built from its Power Query, and the metric views read those views |
| `source_layer_naming` | `src_prefix` | `src_prefix` or `table_name` | The name of those views: `src_<table>` by default, or `<table>`. Any other value is reported as an error for each view; nothing is renamed silently |
| `multi_fact_views` | `off` | `off` or `conformed` | `conformed` adds one combined view per group of facts that a measure over several facts reads. See [measures over several facts](./tool-86-uc-metric-view-generator.md#measures-over-several-facts-multi_fact_views) |

**When to turn read mode on.** When a table's Power Query renames columns, filters rows or transforms them, or reads through a native query. The model then names a column `value` that the warehouse table calls `kbi_value`. Without the source layer the metric view reads the raw table.

**The symptom without it.** The deploy refuses the view with `UNRESOLVED_COLUMN`. In a headless run on 2026-12-14, with read mode off, 9 of 27 metric views were refused this way. The fix is in [the troubleshooting table](../headless-runs.md#troubleshoot-a-run).

**Set the keys headless.** The scaffold's `generate` and `benchmark` runs do not set these keys, and `kasal run config` rewrites `out/config/pipeline_config.json` each time. So the keys go into a reviewed copy, which the runs read instead of the output. Make the copy and add the keys (with `jq`, or with `python3` and `json`):

```bash
jq '. + {"read_from_source_layer": true, "source_layer_naming": "src_prefix"}' \
  out/config/pipeline_config.json > pipeline_config.reviewed.json
```

Then, in `kasal.yml`, point `config_json` of the runs that build the layer at the copy: `benchmark` and any run with the reconciliation loop (see *Which runs build the source layer* below). The `generate` run reads the same copy, so its answer says the metric views read the layer, and the deploy run creates the layer from the DDL that `generate` writes. Replace the existing line of each run; do not add a second key:

```yaml
runs:
  benchmark:
    tool_configs:
      UC Metric View Generator:
        config_json: ${file:pipeline_config.reviewed.json}   # was ${output:config/pipeline_config.json}

  # Optional: the loop also builds the layer during generate and compares it with Power BI (slower).
  generate:
    tool_configs:
      UC Metric View Generator:
        config_json: ${file:pipeline_config.reviewed.json}
        enable_reconciliation: true
        warehouse_id: ${var:warehouse_id}
```

Run these without `config` in the same command, for example `kasal run benchmark benchmark_check …`. Run `config` again only when the Power BI model has changed, and then make the copy again: a copy is not updated by `config`, so after a model change the runs would read a stale copy.

To add `multi_fact_views: conformed`, put it in the same copy. It changes the set of views, so its results are not comparable with a run without it (see [the benchmark](./benchmark.md#what-the-setting-changes)).

**Which runs build the source layer.** The code decides this, not the scaffold:

- The reconciliation loop deploys the source layer during a run. The loop runs inside the generator when `enable_reconciliation` is `true`, or when `warehouse_id` is set and `enable_reconciliation` is not set, and the warehouse and the Power BI credentials are present. Then, before the metric views of each cycle, it deploys the layer's views into the run's catalog and schema, again only when their DDL changed (`services/tools/ucmv_iterative_recon.py`, `_deploy_layer_once`; `services/tools/ucmv_recon_source_layer.py`). Without the warehouse or the credentials the run is single-pass and no layer is built; the answer names what is missing in `reconciliation_skipped`.
- `generate` writes the layer's DDL into its answer (`source_layer_ddl`, with `source_layer_read_mode`) and into `out/generate/source_layer_ddl.json`. That file holds `{}` unless read mode is on. `generate` creates nothing itself unless the loop runs.
- `deploy` creates the layer's views before the metric views when it is given the DDL: `source_layer_ddl_json`, which the scaffold's deploy run reads from that file, or, in a flow, the generator's answer when read mode is on. With no DDL it creates the metric views only, as before. See [tool 88](./tool-88-metric-view-deployer.md#source-layer).
- In the scaffold, `benchmark` is the only run with `enable_reconciliation: true` and `warehouse_id`, so it is the only run that builds the layer during the run. `deploy` creates the layer from the file `generate` wrote, and the deploy step of `pipeline` from the generator's answer. `generate` does not create it.

So a plain `generate` then `deploy` with read mode on creates the layer: `deploy` reads `out/generate/source_layer_ddl.json` and creates the layer's views in the deploy's catalog and schema before the metric views. A dry run only lists them. Each view is reported under `source_layer` in the deploy's result. A metric view that reads a view not in place carries `source_layer_failed`, with the view and the reason. To have the loop build and compare the layer during `generate` as well, keep `enable_reconciliation: true` and `warehouse_id` on that run; it takes longer, and a deploy after it creates the same views again.

**Columns without the loop.** The metric views must name the columns of the views they read. The loop reads those columns from the warehouse once it has created the views (`source_columns_json`). Without the loop nothing is created during `generate`, so the generator reads the columns off the DDL it writes for each view (`metric_view_utils/source_view_columns.py`): the view's final `SELECT`, through `*`, `* EXCEPT (...)`, subqueries, CTEs and embedded rows. It then uses them as the loop uses the columns it reads:

- a reference takes the view's spelling (`MonthName`, not the model's `month_name`; `RunningTotal`, not `running_total`);
- a dimension, measure or join that reads a column the view does not have is left out, with its reason: a calculated column that stays a TODO in the view (`date_id`, `past_flag`), a column the Power Query removes. The reasons are under `limitations.source_column_gaps` and `limitations.dimension_columns_not_in_source_view`;
- a column whose name a materialized view refuses (`Time Period`, `Color Formatting`) gets a physical name (`time_period`) in the DDL and in every reference;
- a combined view of several facts is checked like its facts.

A view whose columns the DDL does not show (a `SELECT *` of a warehouse table) is not checked against a column list, with one exception: the DAX calculated columns it leaves as a `-- TODO calc column` (its `todo_steps`) are known not to be there. A dimension, measure or join that reads one is left out with its reason (`... does not have (a DAX calculated column its source view leaves as a TODO)` under `limitations.source_column_gaps`), and `source_column_check` names any reference to one that is left. Before this, such a reference (`dim_wkctr.cwc_filter`, a join on `source.date_key`) passed the check and failed on deploy with FIELD_NOT_FOUND / UNRESOLVED_COLUMN. The reconciliation loop reads every view's real columns, so nothing changes there. The answer's `source_column_check` lists, per metric view, every reference that the DDL shows to be missing (empty when none), the views it could not check (`unchecked_sources`), and the column names a materialized view would refuse (`source_layer`); each problem is also logged. Switch it off with `use_source_columns: false` in the pipeline config. A deploy that creates the layer takes time: each materialized view takes the warehouse 30 to 40 seconds, so the deploy creates the views of one dependency level four at a time, and the scaffold gives `deploy` 120 minutes.

**A `SELECT *` over a warehouse table whose columns you know.** List them in the pipeline config, and the view's columns are read through the `*` (and `* EXCEPT (...)`, through subqueries) like any other: `"source_table_columns": {"catalog.schema.table": ["col_a", "col_b"]}`. Names match without case or back-quotes, and a listed `schema.table` also matches `catalog.schema.table`. The list must be complete: a column you leave out counts as missing, and a reference to it is left out with its reason. A table not listed stays unchecked, as before. Nothing reads the columns from the warehouse for you here; the reconciliation loop does that itself.

**Two Power BI tables with one join alias.** The config names a join after its dimension table with the prefix taken off, so `C_Dim_Plant` and `Dim_Plant` both become `dim_plant`. A metric view joins an alias once. Since 2026-12-16:

- a join's dimensions are those of the table the join reads: its `_pbi_table`, or the table the config's enrichment join is named after (`<catalog>.<schema>.dim_plant` is `Dim_Plant`). Before, they were the dimensions of whichever table came first in `join_key_map`, so a view joined to `Dim_Plant` got `C_Dim_Plant`'s `plant_desc` and failed on deploy with `FIELD_NOT_FOUND` (live round 3: `fact_pe002`, `fact_pe004`, `fact_pe005`);
- when two tables of one alias are both joined by key (both key on the fact's `plant`), the first stays and the second is not joined (logged), as the deduplication did later before;
- in read mode, a column read through the alias that the bound table lacks and exactly one other table of the alias has gets a join of its own over that table's source view, named after the table (`c_dim_plant`), with the same `ON` clause, when that table has the key column. Otherwise the read is named, with the reason, under `limitations.source_layer_binding.unresolved_shared_reads` and in the report; the joins added are under `split_joins`. A table's columns are its view's when the DDL shows them, else its `dim_columns`.

A config generated from now on still gives both tables the same alias; giving them distinct aliases in the config is an open option.

A dimension column whose Power BI name starts with an underscore (Auto Loader's `_rescued_data`) keeps it in the config's `dim_columns`. A config written before this fix lists `rescued_data`; run `config` again and make the copy again.

**The pipeline run.** It reads the source layer by default. Its generator's `config_json` is a switch-only JSON, `'{"read_from_source_layer": true, "multi_fact_views": "conformed"}'`, the two keys of the benchmark's reviewed config. The flow hands the first crew's pipeline config to the generator and keeps those switches on top (`services/flow_builder/modules/handoff_json.py`, `handoff_config`); a `config_json` with a pipeline config of its own (`join_key_map`, `enrichment_joins`, `filter_sets` or `measure_resolutions`) would be left as it is and stop the handoff, so only switches go there. The generator runs single-pass (no `warehouse_id` on it), writes the layer's DDL into its answer, and the flow's deploy step is handed that answer (`ucmv_output_payload` adds the layer when the step before it, the validator, passes only the YAML on). The deploy step then creates the layer's views before the metric views, as `deploy` does. On 2026-12-16 a fresh `kasal run pipeline` with `config_json: "{}"` deployed 1 of 25 metric views: the others read the raw tables under their Power BI column names and were refused (`UNRESOLVED_COLUMN`, `TABLE_OR_VIEW_NOT_FOUND`). Set `config_json: "{}"` for the raw tables.

Why `generate` does not default to read mode as well: it reads `${output:config/pipeline_config.json}`, which `config` rewrites on every run, and the SDK has no way to add a key on top of a file it hands on, so a switch has nowhere to stay but a reviewed copy. Keeping it there also keeps a recorded `benchmark` comparable with earlier results: the switches change the set of views.

## Generate the metric views

Run the second step:

```bash
kasal run generate
```

The run hands the pipeline config to the UC Metric View Generator as `config_json`: the output of the `config` run, or your reviewed file. It also hands over the six files the `config` run wrote beside it, so the generator works on the model as the `config` run read it. The scaffold already sets these lines under `runs.generate`; this is what they look like:

```yaml
runs:
  generate:
    tool_configs:
      UC Metric View Generator:
        config_json: ${output:config/pipeline_config.json}
        measures_json: ${output:config/measures.json}
        mquery_json: ${output:config/mquery.json}
        relationships_json: ${output:config/relationships.json}
        visual_usage_index: ${output:config/visual_usage_index.json}
        implicit_column_measures: ${output:config/implicit_column_measures.json}
        report_scope: ${output:config/report_scope.json}
```

Keep these lines. Without `measures_json` and `mquery_json` the generator reads the model a second time through the Power BI API, and there many measures come back as a bare column name instead of their DAX, so they cannot be translated. On one real model, 167 of 361 measures (46 %) were translated without the hand-over and 334 of 421 (79 %) with it. This is the same hand-over a flow makes from the config crew to the generator crew. The Power BI credentials stay in the run: the generator uses them only when `measures.json` or `mquery.json` is empty. A file a run reads can be at most 5 MB; a model whose `measures.json` is larger is refused with a message that names the file.

The generator translates the measures and writes:

| File | Content |
|---|---|
| `out/generate/metric_views/<view>.yml` | One metric view definition per fact table |
| `out/generate/sql/<view>.sql` | The statement that deploys that view |
| `out/generate/metric_views.json` | All definitions as one object, for the deploy run |
| `out/generate/report.md` | The migration report, when the run's result carries one |
| `out/generate/review.csv` | One row per measure with status and reason, when the result carries it |

The scaffold gives this run 180 minutes (`timeout_minutes`). That is longer than the token of a CLI profile lasts in an in-process run, and `kasal validate` says so; for a model of real size, set `databricks.auth: env` and sign in with a service principal. For more information, see [sign in to Databricks](../headless-runs.md#sign-in-to-databricks). The translation model is called with the run's Databricks sign-in; `kasal.yml` sets no model URL or token for it. For the generator's options, such as `translation_mode`, `use_llm_fallback` and `inner_dim_joins`, add them under `tool_configs` for `UC Metric View Generator`; they are listed in [tool 86 - UC Metric View generator](./tool-86-uc-metric-view-generator.md).

To change the result, edit your reviewed config and run `generate` again. Once the new run has started, the files the last `generate` wrote are removed, so `out/generate/` never holds views of an earlier attempt. A run that could not start leaves them where they were.

The generator can also write `metric_views/none_allocated_measures.yml`: its worklist of measures it could not place on any table. It is left out of `metric_views.json`, because it is not a view to deploy. A `generate` that produces nothing but that worklist counts as failed.

`kasal run generate` on its own reads the files that an earlier command left in `out/config/`. When one of them does not exist, `kasal validate` and `kasal run` stop with exit code 2 before anything starts, and the message names the missing files: `generate: … do not exist yet — run 'config' first: kasal run config generate`. Run `kasal run config generate` in one command to create them first. An `out/config/` written by an older version of the package has the pipeline config only; run `config` again to get the six other files.

## Deploy the metric views

Run the third step. The scaffold's `deploy` run sets `dry_run: true` explicitly, so nothing is sent to Databricks: the result lists the views and where they would go. The setting matters: a Metric View Deployer with no `dry_run` setting deploys for real. A `dry_run: true` set here cannot be overridden by the agent when it calls the tool.

```bash
kasal run deploy
```

Read `out/deploy/result.json` for the outcome. To create the views, set `warehouse_id` under `variables`, change the existing `dry_run: true` line of the `deploy` run to `dry_run: false`, and run `deploy` again. `kasal validate` refuses a real deploy with an empty `warehouse_id`, and reports it as `'Metric View Deployer' would create the views (dry_run is not true) and warehouse_id is empty`.

```yaml
runs:
  deploy:
    definition: crews/crew_metric_view_deployer.json
    tool_configs:
      Metric View Deployer:
        yaml_specs_json: ${output:generate/metric_views.json}
        catalog: ${var:catalog}
        schema_name: ${var:schema_name}
        warehouse_id: ${var:warehouse_id}
        dry_run: false
```

Run `generate` with the catalog and schema the views will finally live in. The generator writes that catalog and schema into each definition, as the `source` of the view and of its joins, so the views name their tables, their source views and each other by the target `generate` ran with. The deployer's `catalog` and `schema_name` only set where a view is created: change them at `deploy` alone and the views land in the new place and still read from `<first catalog>.<schema>.<view>`. To move views that are already generated, either run `generate` again with the new target, or give the `Metric View Deployer` a `catalog_remap`: a JSON object of old name to new name, for example `catalog_remap: '{"dev_catalog.sales": "prod_catalog.sales"}'`. It replaces the old text wherever it occurs in a definition, not only in table names, so use a name that is specific enough (catalog and schema together), and run a dry run first: its result carries the definitions as they would be deployed, under `yaml`.

A deploy that creates only some of the views does not pass as done. When the deployer reports a view as failed, as deployed without its measures, or as deployed without its grants, or when it skipped every view, the run ends as `FAILED` and the message names the first one; the rest are under `tool_errors` in `out/deploy/result.json`. For the deployer's other modes (`verify`, `check`) and options, see [tool 88 - metric view deployer](./tool-88-metric-view-deployer.md).

You can name several runs in one command; they execute in order and stop at the first that does not succeed:

```bash
kasal run generate deploy
```

## Build the dashboard in the same command

The scaffold's `deploy` run has `dashboard: true`. When the deploy creates views (`dry_run: false`), the same command then builds an AI/BI dashboard of the report, as the product's Import BI does in one action:

```bash
kasal run config generate deploy
```

After `deploy`, three runs follow by themselves, each a crew with one tool, each handing its result to the next through its folder:

| Step | Tool | Reads | Writes |
|---|---|---|---|
| `dashboard_report` | Power BI Report References Tool (78), `output_format: json` | The report of `report_id` | `report_references.json`: its pages and visuals |
| `dashboard_mapping` | PBI Visual-UCMV Mapper (94) | `report_references.json`, and `deploy/deployed_views.json`: the views this deploy created, with their full names | `visual_mappings.json`: each visual and the view it maps to |
| `dashboard_publish` | Databricks Dashboard Creator (95) | `visual_mappings.json` | The dashboard in the workspace; `dashboard.json` and `coverage.md` |

No view name or id is typed anywhere: the mapper reads the views from the deploy's own output, so the dashboard draws on exactly what this command created. The title and the folder are `dashboard_title` and `dashboard_folder` under `variables` (the scaffold has `Migrated Power BI report` in `/Workspace/Shared`). A dashboard of that name in that folder is updated in place, so with a [model list](#migrate-many-models-with-one-command) give each model its own `dashboard_title`; `kasal validate` warns when all models would write the same one.

The command's output ends with the dashboard: its name, its workspace path, its link, how many visuals were rebuilt, and the coverage report. A model list has the same line per model, and `summary.md` of the `dashboard_publish` run lists them:

```text
Dashboard: 'Migrated Power BI report' at /Workspace/Shared/Migrated Power BI report.lvdash.json — https://<workspace-host>/sql/dashboardsv3/… (14 visual(s), 85.7 % rebuilt: 12 mapped, 2 unmapped); coverage: /path/to/pbi-migration/out/dashboard_publish/coverage.md
```

**A report that maps in part is published.** A visual that maps to no metric view is left out of the dashboard and listed in `out/dashboard_publish/coverage.md` with the reason; the run stays `COMPLETED`. Only a report of which no visual maps leaves nothing to publish: then `dashboard_publish` is `FAILED` with the creator's message, and the metric views of the command stay deployed.

**A deploy that creates part of the views still gets its dashboard.** When some metric views deploy and others fail (a statement error, a view whose source is missing), the `deploy` run is `FAILED` and the command exits `1`, as for any tool error. The views it did create exist all the same, so the three dashboard runs still follow it and report their own status, built from those views. The progress says so: `deploy: 28 of 29 metric view(s) deployed — the dashboard steps still run, built from those 28; not deployed: sales (…)`. The list of created views is the failed run's `out/deploy/.failed/deployed_views.json` (the same structure as a successful deploy's), handed to `dashboard_mapping` for this command only: `out/deploy/` keeps the outputs of its last successful run, which the next command and `--resume` read. `coverage.md` gets a section `Metric views not deployed` with each missing view and the reason, and the dashboard line at the end adds `built from 28 of 29 metric view(s), not deployed: sales (…)`. A visual that reads only a missing view is listed as not mapped. Fix the views and run the command again to rebuild the dashboard with every view. Another run named after the dashboard runs is not started (`deploy: did not succeed; skipping …`). When no view was created, or the deploy timed out or ended before the deployer answered, there is nothing to draw from: the dashboard runs are skipped and the command says why (`deploy: no dashboard — no metric view was deployed …`).

The `dashboard` flow (below) has no such gate: it does not read the deploy's output, and like any run it is not started after a run of the same command that failed. Import BI in the app is unchanged.

**A dry run builds no dashboard.** With `dry_run: true` (the scaffold's default) nothing is created that a dashboard could draw from, so the three runs are left out and the command prints `deploy: no dashboard — the deploy is a dry run …`. The exit code is unaffected. `dashboard: false` leaves them out always.

**Approvals.** The three runs are crews, which have no approval gate, so nothing is approved for you. To review the report reading and the mapping before the dashboard is made, set `dashboard: false` and run the `dashboard` flow: it stops at its two gates, and with `auto_approve: false` an in-process run ends as `WAITING_FOR_APPROVAL` at the first (on a deployed Kasal you approve it in the UI). If you point one of the `dashboard_*` runs at a flow with gates, it follows its own `auto_approve` the same way.

`kasal validate config generate deploy` checks the three runs too once the deploy is real, and its `OK:` line names them. `dashboard: true` on a run without the Metric View Deployer, or in a file that lacks one of the three runs, is refused with exit code 2.

## Run the whole pipeline as one flow

The run `pipeline` executes `flows/flow_ucmv_full_pipeline.json`: five crews in one run, each handing its result to the next (pipeline config, metric views, validation, deploy, Genie space). `crews` lists the crew files the flow is built from.

**The flow deploys before it builds the Genie space.** A Genie space reads only views that exist, and a fresh schema has none, so the `Metric View Deployer` step creates the metric views (and, in read mode, the source-layer views they read, taken from the generator's answer) after the second approval gate. The scaffold gives it `dry_run: false` and the `warehouse_id`; `kasal validate` blocks the run until `warehouse_id` is set. The Genie step then uses the views the deployer created (`deployment_results`, status `deployed…`), not a failed or skipped one. Before 2026-12-16 the flow had no deploy step: on a fresh schema the Genie API refused the space (HTTP 403, `Table … does not exist`) and the run still ended `COMPLETED` with exit code 0.

- With `dry_run: true` the deployer creates nothing, and the Genie step stops with `no metric view was deployed before the Genie step (the deploy was a dry run)`: the run fails.
- A Genie step handed the generator's answer directly (a flow of your own without a deploy step) takes the names a deploy creates (the Power BI table in lower case, `ft_bpc003`), and leaves out the catch-all `none_allocated_measures` and every view without a measure. If the views are not there, the Genie API's refusal fails the run, and the error says to deploy first.
- To keep the views you deployed and only rebuild the space, run `deploy` once and leave the flow; the deploy step replaces views of the same name.
- **Sample questions.** Without `sample_questions` on the Genie step (the example crew file sets none) the space gets up to five questions written from the views it reads: a measure of each view by one of its dimensions (`What is the net revenue by region?`), or by a period (`How does the net revenue change by fiscal month?`), the views taken in turn (`services/tools/genie_space_questions.py`, no LLM). A measure that returns text or a flag is never asked about, an `APPROXIMATION` only when a view has nothing else, and a key column (`*_id`, `*_key`) is not a dimension to ask by. The questions are in the result (`sample_questions`). Set `sample_questions` (one per line, or a JSON list) to use your own. Before 2026-12-16 the example crew file set four generic questions (`What was total revenue last month?`) that named no measure of the views.

The generator's answer also lists a `view_name` per table under `specs_summary` (`mv_bpc003`); the deployer does not use it. The views are created under the table key in lower case, which is what `deployed_views.json` and the Genie space name.

```bash
kasal run pipeline
```

Two things differ from the three single runs:

- **There is no file to review between the steps.** The flow hands the proposed config straight to the generator. It does so only when the generator crew brings no pipeline config of its own (switches only are kept on top), which is why the scaffold sets `config_json` of the `UC Metric View Generator` in this run to the read-mode switches: the example crew file carries a sample config, and this replaces it (see *The pipeline run* under [settings that decide the result](#settings-that-decide-the-result-the-source-layer)). The flow has two approval gates instead: after the metric views are generated and after they are validated.
- **The checks cover the whole flow.** A tool error of any crew in the flow fails the run: the answers of the earlier crews are read from the run's traces.
- **A gate ends an in-process run.** With `auto_approve: false` the run ends as `WAITING_FOR_APPROVAL` at the first gate. On a deployed Kasal (`server.url`) the run keeps waiting and you approve it in the UI. `auto_approve: true` passes both gates unattended.

Use the three single runs while you are still tuning the config, and the flow for a model whose config you trust. The scaffold gives the flow 240 minutes.

The scaffold has one more flow, `dashboard`: it reads the report's visuals, maps them to metric views and creates an AI/BI dashboard, the reviewed alternative to [the dashboard steps after a deploy](#build-the-dashboard-in-the-same-command). It maps to the metric views of the latest `generate` or `pipeline` run in the project's data directory, so run one of those first. It stops twice for approval.

## Migrate many models with one command

A model list runs the same runs once per Power BI model. Write the list into `kasal.yml`, or into a file of its own:

```yaml
models:
  - name: sales                 # optional; without it the dataset id is the name
    workspace_id: 00000000-0000-0000-0000-000000000011
    dataset_id: 00000000-0000-0000-0000-000000000012
    variables:                  # any other variable that differs for this model
      report_id: 00000000-0000-0000-0000-000000000013
      schema_name: sales_metrics
  - name: finance
    workspace_id: 00000000-0000-0000-0000-000000000011
    dataset_id: 00000000-0000-0000-0000-000000000022
    variables:
      report_id: 00000000-0000-0000-0000-000000000023
      schema_name: finance_metrics
```

```bash
kasal run config generate                       # the list in kasal.yml
kasal run config generate --models models.csv   # or a list in a file
```

A CSV file has a header row. The columns `name`, `workspace_id` and `dataset_id` are those fields; every other column is a variable of that name, and an empty cell sets nothing:

```text
name,workspace_id,dataset_id,report_id,schema_name
sales,00000000-0000-0000-0000-000000000011,00000000-0000-0000-0000-000000000012,00000000-0000-0000-0000-000000000013,sales_metrics
finance,00000000-0000-0000-0000-000000000011,00000000-0000-0000-0000-000000000022,00000000-0000-0000-0000-000000000023,finance_metrics
```

What a model changes:

- **Variables.** A model's variables override the `variables` of the file for its runs, and `--var` overrides both. `${var:model_name}` is the model's name.
- **Output folder.** Each model writes to `out/<run>/<model>/`. A file one run hands to the next stays inside the model: for `sales`, `${output:config/pipeline_config.json}` reads `out/config/sales/pipeline_config.json`. The name becomes a folder name, so it holds only letters, digits, `.`, `_` and `-`.
- **Order.** All runs of the first model, then all runs of the second.

What the command does after a failure, and at the end:

| Behavior | Default | Flag |
|---|---|---|
| Carry on after a model that fails | Yes for a model list. A run that reads the output of a failed run of the same model is skipped | `--fail-fast` stops the whole command at the first failure. `--keep-going` gives a command without a model list the same behavior |
| Run models side by side | No, one after another | `--parallel N`, at most 8, on a deployed Kasal only |
| Skip what succeeded in the last command | No | `--resume` |

The command ends with one line per model and run, and writes the same rows to `out/<run>/summary.md` and `out/<run>/summary.json`: status, measures translated and untranslated, measures compared and the matching share, metric views deployed, time and error. A number is a dash (`null` in the JSON) when the run did not report it; the `config` run reports none. The files are rewritten after each model, so a command that is interrupted leaves the rows of the models that finished. The exit code is 0 only when every model succeeded.

`--resume` reads `out/<run>/summary.json`. It skips a model's run that succeeded in the last command and whose `result.json` is still in its folder, and runs the rest. When an earlier run of a model runs again, the later runs of that model run again too.

**In-process runs are sequential.** Without `server.url`, Kasal runs inside the command on `server.data_dir`, which one command and one run at a time may use. `--parallel 2` is refused there with a message that says so. Against a deployed Kasal, each model is its own execution through the API and up to eight run at once. Each run calls Power BI, which throttles callers; the Power BI tools wait and retry a throttled call themselves, so a higher number mostly adds waiting.

**Each model gets crews of its own on the server.** A run's values reach its tools through the crew as it is saved, so every model's crew is saved under `<crew name> [<model>]`, and a flow under `<flow name> [<model>]`. Two models never share a crew: side by side, the second would overwrite the values of the first while it runs. These crews are kept after the run. The run record on the server points at the crew it ran, and the next command updates the same crews in place, so their number is the number of models and does not grow. On a deployed server the next command therefore needs `--replace`, as for any crew that is already saved there. Like every imported crew, they hold the run's tool settings, credentials included; delete them in the UI when the migration is done.

The four command-line-only switches work as for a single run: `--allow-host`, `--replace`, `--enable-tools` and `--trust` cannot be set in the model list either.

## Use another Power BI sign-in

The scaffold uses service principals. The Power BI tools accept three sign-ins, and the keys you put under `tool_configs` decide which one is used:

| Sign-in | Keys | Notes |
|---|---|---|
| Service principal | `tenant_id`, `client_id`, `client_secret` | What the scaffold uses |
| Service account | `tenant_id`, `client_id`, `username`, `password` | A user with a password; often blocked by multi-factor authentication |
| User token | `access_token` | A token you obtained yourself; it expires |

Set `auth_method` to force one when the keys of more than one are present. The Pipeline Config Generator needs the admin service principal (`admin_client_id`, `admin_client_secret`) in addition, for the admin scanner. To use a service account, add two entries to the existing `secrets.keys` mapping, store their values in the scope under those key names, and reference them from the run. Do not add a second `secrets:` or `runs:` block:

```yaml
secrets:
  keys:
    # ...the five entries of the scaffold stay as they are, and these are added:
    username: service-account-user
    password: service-account-password

runs:
  generate:
    tool_configs:
      UC Metric View Generator:
        username: ${secret:username}
        password: ${secret:password}
```

## Keep the project in git

Commit the files that define the migration, and leave out what a run produces:

| Path | Commit | Why |
|---|---|---|
| `kasal.yml` | Yes | It holds names and ids, no credentials |
| `crews/`, `flows/` | Yes | The definitions the runs execute |
| `pipeline_config.reviewed.json` | Yes | The reviewed input of `generate` |
| `models.csv` | Yes | The model list, when you keep it in a file. It holds ids and names; keep credentials out of its variables |
| `.kasal/` | No | The local database and logs. It holds the tool settings of the imported crews, credentials included; `kasal init` adds it to `.gitignore` |
| `out/` | No | Run output; the files a run writes are replaced by the next run of the same name. `kasal init` adds it to `.gitignore`. Copy what you want to keep, such as the metric view YAML files, to a tracked folder |

Output files never contain the run's inputs, and credentials are replaced in the records before they are written. The data files (`pipeline_config.json`, the six files beside it, the metric views, `metric_views.json`) are never rewritten: one that would contain a credential of the run is not written at all, and the run fails. For the rules, see [credentials in output](../headless-reference.md#credentials-in-output).

## Related

- [Run Kasal without the UI](../headless-runs.md): modes, sign-in, CI and troubleshooting.
- [Headless reference](../headless-reference.md): every `kasal.yml` key and reference kind.
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md): the same pipeline in the UI, with the review explained in depth.
- [From generated to production-ready metric views](./ucmv-production-readiness.md): the steps after this guide.
- [Authentication and service principal setup](./01-authentication-setup.md)

Back to the [Power BI integration hub](./README.md).
