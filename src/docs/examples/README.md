# Kasal example crews and flows

Ready-to-import JSON definitions for the Power BI → Unity Catalog Metric View (UCMV) migration pipeline.

> [!TIP]
> Use the **BI Specialist teamspace** (built into Kasal) for zero-config setup.
> All 9 pipeline crews are pre-seeded with tools enabled — just fill in your credentials.
>
> These JSON files are for users who want to **customise** beyond the defaults or import
> individual crews into other teamspaces.

---

## How to import

1. Go to **Crews** or **Flows** in the Kasal UI
2. Click **Import** and upload the JSON file
3. Fill in the credential placeholders in the tool config
4. Save and run

---

## Available crew templates

### UCMV generation pipeline

| File | Tool | Purpose |
|------|------|---------|
| `crew_ucmv_pipeline_config_generator.json` | 90 | Extract PBI metadata via API, propose pipeline config |
| `crew_uc_metric_view_generator.json` | 86 | Generate UC Metric View YAML + Spark SQL from config |
| `crew_ucmv_quality_validator.json` | 91 | Validate translated measures against original DAX |
| `crew_metric_view_deployer.json` | 88 | Deploy UCMV definitions to Databricks |

### Genie Space and dashboard pipeline

| File | Tool | Purpose |
|------|------|---------|
| `crew_ucmv_genie_config_generator.json` | 93 | Auto-generate Genie Space configuration from deployed UCMVs |
| `crew_genie_space_generator.json` | 92 | Create or update a Databricks Genie Space |
| `crew_pbi_report_references.json` | 78 | Extract visual-to-measure references from Fabric reports |
| `crew_pbi_visual_ucmv_mapper.json` | 94 | Map PBI visuals to UC Metric View metric views |
| `crew_databricks_dashboard_creator.json` | 95 | Create Databricks AI/BI (Lakeview) dashboard |

### Combined pipelines (single import)

| File | Tools | Purpose |
|------|-------|---------|
| `crew_ucmv_deploy_genie_space_pipeline.json` | 86+88+92 | Generate UCMVs, deploy them, then create a Genie Space, as three tasks of one crew |

> [!WARNING]
> Tool output is handed from one step to the next only between the crews of a
> **flow**. Inside one crew it is not: the deployer and the Genie task receive the
> generator's answer only as task context (for a real model several megabytes, which
> no model accepts), and their tools get no specs. Run as it is, this crew fails at
> the deployer with "No metric view specs found". Use it only with the specs set in
> the tool settings (the deployer's `yaml_specs_json`, the Genie Space Generator's
> `ucmv_output` or `additional_tables`).
>
> For generate → deploy → Genie in one go, use the full pipeline flow (below). Without
> the UI, that is the `pipeline` run of the `kasal init` settings file; step by step, it
> is the `generate` and `deploy` runs (the deployer reads `generate`'s
> `metric_views.json`).

### Flow definitions

A flow file names its crews and their tasks by id. Each flow below uses the ids
of the crew files listed beside it, so the crew files and the flow file belong
together: import (or list) exactly those crews with the flow.

| File | Purpose | Crew files it needs |
|------|---------|---------------------|
| `flow_ucmv_full_pipeline.json` | Config Generator → UCMV Generator → Validator → Deployer → Genie Space. Stops for approval after the generator and after the validator (before anything is deployed). The deployer creates the metric views the Genie space reads; set its `warehouse_id` and `dry_run: false`. | `crew_ucmv_pipeline_config_generator.json`, `crew_uc_metric_view_generator.json`, `crew_ucmv_quality_validator.json`, `crew_metric_view_deployer.json`, `crew_genie_space_generator.json` |
| `flow_ucmv_plus_validation.json` | Config Generator → UCMV Generator → Validator. Stops for approval before the generator and before the validator. | `crew_ucmv_pipeline_config_generator.json`, `crew_uc_metric_view_generator.json`, `crew_ucmv_quality_validator.json` |
| `flow_pbi_to_dashboard_pipeline.json` | References → Visual Mapper → Dashboard Creator. Stops for approval after the references and after the mapping. | `crew_pbi_report_references.json`, `crew_pbi_visual_ucmv_mapper.json`, `crew_databricks_dashboard_creator.json` |

> [!NOTE]
> An imported crew gets new ids in the installation it is imported into.
> `kasal run` re-points a flow at the crews it imported. The UI's flow import
> saves the flow as it is in the file and does not re-point it.

In a flow, the UCMV Generator receives the pipeline config from the Config
Generator only when its own `config_json` is empty. `crew_uc_metric_view_generator.json`
ships a sample `config_json`; clear it (`{}`) when the crew runs inside a flow.

### Reference data

| File | Purpose |
|------|---------|
| `pbi_report_references_pe002_demo.json` | Sample report references output (PE002 dataset) |
| `genie_space_config_example_iom004.json` | Sample Genie Space config (example IOM004 dataset) |

`genie_space_config_example_iom004.json` holds the settings of
`crew_genie_space_generator_example_iom004.json` for a dataset that does not come
with Kasal: a metric view `iom004_example` and the dimension tables `dim_customer`,
`dim_material`, `dim_sales_organization` and `dim_fiscal_period`. It shows the shape
of a full Genie configuration. Before you use it, replace `<YOUR_CATALOG>` and
`<YOUR_SCHEMA>` (in `catalog`, `schema_name` and every table name in the
instructions, joins and SQL) with where your tables are, rename the tables and
columns to yours, and set `warehouse_id`. In the UI, load the file with
**Load Config from JSON** in the tool settings; without the UI, give its values in
the run's `tool_configs`. `kasal init` copies both reference files into
`reference/`.

---

## Required credentials

| Placeholder | Where to find it |
|-------------|-----------------|
| `<YOUR_AZURE_TENANT_ID>` | Azure Portal → Azure Active Directory → Overview |
| `<YOUR_SP_CLIENT_ID>` | Azure Portal → App registrations → your app |
| `<YOUR_SP_CLIENT_SECRET>` | Azure Portal → App registrations → Certificates & secrets |
| `<YOUR_ADMIN_SP_CLIENT_ID>` | The app registration allowed to call the Power BI admin scanner |
| `<YOUR_ADMIN_SP_CLIENT_SECRET>` | That app registration's secret |

No Databricks token goes into a crew file: the tools and the translation model
use the Databricks sign-in of the run.

Every agent in these files uses the model `databricks-claude-sonnet-4-5`. To use
another one, change the agent's `llm` to a model of your installation's catalogue.

> [!IMPORTANT]
> Store credentials in Kasal **Settings → API Keys** — never hardcode them in crew configs.

---

## Running these files without the UI

The `kasal` pip package runs these crews and flows from the command line, with
one settings file (`kasal.yml`) for the identifiers, targets and the names of the
secrets:

```bash
kasal init my-project      # writes kasal.yml and copies these files into crews/ and flows/
kasal validate -f my-project/kasal.yml
kasal run -f my-project/kasal.yml config generate
```

See [Installing Kasal with pip](../PIP_PACKAGE.md).

## Related

- [UC Metric View pipeline config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md) — config reference for these crews
- [Power BI tools reference](../powerbi/README.md) — the tools used by the pipeline
- [Genie superstore insights blueprint](../Blueprints/Genie_as_Backend%20_for_Agent_Workflows/README.md) — a worked Genie-backed example

Back to the [documentation hub](../README.md).
