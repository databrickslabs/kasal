# Power BI to metric views without the UI

How to migrate a Power BI semantic model to Unity Catalog Metric Views from a terminal with `kasal run`: three runs, linked by files you can review and keep in git. For engineers who want the migration as a repeatable job rather than a canvas session.

- [At a glance](#at-a-glance)
- [Before you begin](#before-you-begin)
- [Create the project](#create-the-project)
- [Store the Power BI credentials](#store-the-power-bi-credentials)
- [Propose the pipeline config](#propose-the-pipeline-config)
- [Review the pipeline config](#review-the-pipeline-config)
- [Generate the metric views](#generate-the-metric-views)
- [Deploy the metric views](#deploy-the-metric-views)
- [Run the whole pipeline as one flow](#run-the-whole-pipeline-as-one-flow)
- [Use another Power BI sign-in](#use-another-power-bi-sign-in)
- [Keep the project in git](#keep-the-project-in-git)
- [Related](#related)

## At a glance

Three runs, each a crew with one tool. Each run writes its result to its own folder under `out/`, and the next run reads it from there:

```mermaid
flowchart LR
    PBI[("Power BI<br/>semantic model")] --> C["kasal run config<br/>Tool 90"]
    C -->|"out/config/<br/>pipeline_config.json"| G["kasal run generate<br/>Tool 86"]
    C -.->|"copy"| RV{{"You review and edit<br/>pipeline_config.reviewed.json"}}
    RV -.->|"read as your own file"| G
    PBI -.->|"measures and queries,<br/>read again"| G
    G -->|"out/generate/<br/>metric_views.json"| D["kasal run deploy<br/>Tool 88, dry run"]
    G --> F["out/generate/<br/>metric_views/*.yml<br/>sql/*.sql"]
    D -->|"dry_run: false"| UC[("Unity Catalog<br/>metric views")]
```

The runs of the scaffold are:

| Run | Crew file | Tool | Reads | Writes |
|---|---|---|---|---|
| `config` | `crew_ucmv_pipeline_config_generator.json` | Pipeline Config Generator (90) | The Power BI model | `out/config/pipeline_config.json` |
| `generate` | `crew_uc_metric_view_generator.json` | UC Metric View Generator (86) | `${output:config/pipeline_config.json}`, the Power BI model | `out/generate/metric_views/*.yml`, `out/generate/sql/*.sql`, `out/generate/metric_views.json` |
| `deploy` | `crew_metric_view_deployer.json` | Metric View Deployer (88) | `${output:generate/metric_views.json}` | `out/deploy/result.json` |
| `pipeline` | `flow_ucmv_full_pipeline.json` | Tools 90, 86, 91 and 92 in one flow of four crews | The Power BI model | `out/pipeline/…` |
| `dashboard` | `flow_pbi_to_dashboard_pipeline.json` | Tools 78, 94 and 95 in one flow of three crews | The report, and the metric views of the latest `generate` or `pipeline` run | `out/dashboard/…` |

## Before you begin

You need:

- The `kasal` package and a Databricks sign-in. For more information, see [run Kasal without the UI](../headless-runs.md#before-you-begin).
- Two Power BI service principals: one that is a member of the report's workspace and reads the semantic model, and one that may call the Power BI admin scanner. For how to create them, see [authentication and service principal setup](./01-authentication-setup.md).
- The ids of the Power BI workspace, the semantic model (dataset) and the report. They are in the report's URL: `/groups/<workspace-id>/reports/<report-id>`; the dataset is under the report's settings.
- A target catalog and schema in Unity Catalog, and the id of a SQL warehouse for the deploy step.
- A Databricks secret scope you can read, or the credentials as `KASAL_SECRET_<NAME>` environment variables.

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

Store each one, then check that all of them can be read:

```bash
databricks secrets create-scope powerbi --profile <profile>
databricks secrets put-secret powerbi client-secret --profile <profile>         # prompts for the value
databricks secrets put-secret powerbi admin-client-secret --profile <profile>
databricks secrets put-secret powerbi tenant-id --string-value <tenant-id> --profile <profile>
databricks secrets put-secret powerbi client-id --string-value <client-id> --profile <profile>
databricks secrets put-secret powerbi admin-client-id --string-value <admin-client-id> --profile <profile>
kasal validate --check-secrets
```

## Propose the pipeline config

Run the first step:

```bash
kasal run config
```

The crew calls the Pipeline Config Generator, which reads the model's measures, relationships and table sources from Power BI and proposes a pipeline config. The run writes `out/config/pipeline_config.json`. The scaffold gives it 30 minutes. For what the tool reads and which service principal each call uses, see [tool 90 - pipeline config generator](./tool-90-pipeline-config-generator.md).

## Review the pipeline config

Most keys of the proposed config are extracted; a few depend on knowledge that is not in Power BI, and those decide how many measures translate. For which keys to check and in what order, see the [UCMV pipeline config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md) and [phase 3 of the migration guide](./ucmv-migration-guide.md#phase-3-human-review).

Do not edit the file inside `out/config/`. `pipeline_config.json` is written again by every `kasal run config`, so an edit there is lost with the next one. Copy the file to one of your own, edit the copy, and read it in the `generate` run instead of the output. A file of your own is never removed, also when it lies in the output folder:

```bash
cp out/config/pipeline_config.json pipeline_config.reviewed.json
```

```yaml
  generate:
    tool_configs:
      UC Metric View Generator:
        config_json: ${file:pipeline_config.reviewed.json}
```

Commit the reviewed file: it is the input the metric views were generated from. To skip the review, leave `config_json: ${output:config/pipeline_config.json}` as the scaffold has it.

## Generate the metric views

Run the second step:

```bash
kasal run generate
```

The run hands the pipeline config to the UC Metric View Generator as `config_json`: the output of the `config` run, or your reviewed file. The generator reads the measures and queries from Power BI again with the same credentials, translates them, and writes:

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

`kasal run generate` on its own reads the pipeline config that an earlier command left in `out/config/`, and `kasal validate` prints a warning that it does. When that file does not exist, the run is refused: run `kasal run config generate`.

## Deploy the metric views

Run the third step. The scaffold's `deploy` run sets `dry_run: true` explicitly, so nothing is sent to Databricks: the result lists the views and where they would go. The setting matters: a Metric View Deployer with no `dry_run` setting deploys for real. A `dry_run: true` set here cannot be overridden by the agent when it calls the tool.

```bash
kasal run deploy
```

Read `out/deploy/result.json` for the outcome. To create the views, set `warehouse_id` under `variables`, change `dry_run` to `false` for the `Metric View Deployer`, and run `deploy` again. `kasal validate` refuses a real deploy with an empty `warehouse_id`.

```yaml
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

A deploy that creates only some of the views does not pass as done. When the deployer reports a view as failed, as deployed without its measures, or as deployed without its grants, or when it skipped every view, the run ends as `FAILED` and the message names the first one; the rest are under `tool_errors` in `out/deploy/result.json`. For the deployer's other modes (`verify`, `check`) and options, see [tool 88 - metric view deployer](./tool-88-metric-view-deployer.md).

You can name several runs in one command; they execute in order and stop at the first that does not succeed:

```bash
kasal run generate deploy
```

## Run the whole pipeline as one flow

The run `pipeline` executes `flows/flow_ucmv_full_pipeline.json`: four crews in one run, each handing its result to the next (pipeline config, metric views, validation, Genie space). `crews` lists the crew files the flow is built from.

```bash
kasal run pipeline
```

Two things differ from the three single runs:

- **There is no file to review between the steps.** The flow hands the proposed config straight to the generator. It does so only when the generator crew brings no pipeline config of its own, which is why the scaffold sets `config_json: "{}"` for the `UC Metric View Generator` in this run: the example crew file carries a sample config, and this clears it. The flow has two approval gates instead: after the metric views are generated and after they are validated.
- **The checks cover the whole flow.** A tool error of any crew in the flow fails the run: the answers of the earlier crews are read from the run's traces.
- **A gate ends an in-process run.** With `auto_approve: false` the run ends as `WAITING_FOR_APPROVAL` at the first gate. On a deployed Kasal (`server.url`) the run keeps waiting and you approve it in the UI. `auto_approve: true` passes both gates unattended.

Use the three single runs while you are still tuning the config, and the flow for a model whose config you trust. The scaffold gives the flow 240 minutes.

The scaffold has one more flow, `dashboard`: it reads the report's visuals, maps them to metric views and creates an AI/BI dashboard. It maps to the metric views of the latest `generate` or `pipeline` run in the project's data directory, so run one of those first. It also stops twice for approval.

## Use another Power BI sign-in

The scaffold uses service principals. The Power BI tools accept three sign-ins, and the keys you put under `tool_configs` decide which one is used:

| Sign-in | Keys | Notes |
|---|---|---|
| Service principal | `tenant_id`, `client_id`, `client_secret` | What the scaffold uses |
| Service account | `tenant_id`, `client_id`, `username`, `password` | A user with a password; often blocked by multi-factor authentication |
| User token | `access_token` | A token you obtained yourself; it expires |

Set `auth_method` to force one when the keys of more than one are present. The Pipeline Config Generator needs the admin service principal (`admin_client_id`, `admin_client_secret`) in addition, for the admin scanner. To use a service account, add the two secrets and reference them:

```yaml
secrets:
  keys:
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
| `.kasal/` | No | The local database and logs. It holds the tool settings of the imported crews, credentials included; `kasal init` adds it to `.gitignore` |
| `out/` | No | Run output; the files a run writes are replaced by the next run of the same name. `kasal init` adds it to `.gitignore`. Copy what you want to keep, such as the metric view YAML files, to a tracked folder |

Output files never contain the run's inputs, and credentials are replaced in the records before they are written. The data files (`pipeline_config.json`, the metric views, `metric_views.json`) are never rewritten: one that would contain a credential of the run is not written at all, and the run fails. For the rules, see [credentials in output](../headless-reference.md#credentials-in-output).

## Related

- [Run Kasal without the UI](../headless-runs.md): modes, sign-in, CI and troubleshooting.
- [Headless reference](../headless-reference.md): every `kasal.yml` key and reference kind.
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md): the same pipeline in the UI, with the review explained in depth.
- [From generated to production-ready metric views](./ucmv-production-readiness.md): the steps after this guide.
- [Authentication and service principal setup](./01-authentication-setup.md)

Back to the [Power BI integration hub](./README.md).
