# Tool 98 - UCMV Drift Monitor

**What it is:** Compares deployed UC metric views with the Power BI model they were generated from, as it is today. It reports every measure that changed, was added or was removed in Power BI, and proposes a patch to the deployed YAML that adds or re-translates only those measures.

**Crew:** "UCMV Drift Monitor" (crew 11) in the BI Specialist workspace. Run it manually or on a schedule.

---

## Why it exists

A metric view that a person verified starts to drift as soon as the Power BI model changes: a measure's DAX is edited, a KPI is added, another is removed. Running the generator again would re-translate every measure, including the verified ones. The drift monitor treats the deployed view as the verified baseline and touches only what Power BI changed.

## How it works

1. Extracts today's model with the Pipeline Config Generator (tool 90), with the same Power BI credentials as the conversion pipeline. Visuals are not compared.
2. Reads each monitored view's deployed YAML from Unity Catalog. This is the baseline.
3. Matches today's measures to the deployed ones by the `PBI: <name>` tag in the measure comment, then by the generated YAML name, then by display name.
4. Classifies each measure (see below). A measure is `unchanged` when the `dax#…` fingerprint in its comment equals the fingerprint of today's DAX. The fingerprint ignores formatting, comments, `BLANK()` and the date-window scaffolding variables the generator removes before translating.
5. Translates only the new and changed measures (UC Metric View Generator on that subset). The generator reads what the deployed views read: if a view reads the source layer (`src_<table>`), the call runs in read mode with that layer's real columns.
6. Appends the new measures and replaces the changed ones in the baseline YAML. A structural check rejects any patch that alters anything else in the view.

On an unchanged model the result is 0 changed and 0 new, and the generator is not called.

## Measure statuses

| Status | Meaning | Translated? |
|---|---|---|
| `unchanged` | Fingerprint matches today's DAX | No |
| `changed_in_pbi` | Fingerprint differs: the DAX changed | Yes, replaces the measure |
| `legacy_unverified` | Matched, but deployed before fingerprints existed. With `llm_compare_legacy` an LLM labels it `possibly_changed` or `unchanged_llm` | Only `possibly_changed`, and applied only with `apply_suspected_changes` |
| `new_in_pbi` | Not deployed, and its primary fact table maps to a monitored view | Yes, appended |
| `recorded_untranslatable` | Not deployed as itself, but the view records it: in the view comment's `Untranslatable:` list, or as SWITCH branch measures. A DAX change to it is not detected | No |
| `unassigned` | Not deployed, and its primary fact table is not one of the monitored views | No |
| `removed_from_pbi` | Deployed with a Power BI tag, but Power BI no longer has it. Kept in the view | No (flag only) |
| `baseline_only` | Deployed, no Power BI tag, matched nothing (a base column measure or a hand-written one) | No |

A new measure is placed by its primary allocation (`proposed_allocation`) only. Secondary allocations, such as the calendar a measure filters on, do not decide its view.

## Configuration

| Parameter | Description |
|---|---|
| `ucmv_names` | Deployed views to monitor: `catalog.schema.view` names or Catalog Explorer URLs, as a JSON list or one per line |
| `warehouse_id` | SQL warehouse used to read the deployed views (required) |
| `databricks_host` | Workspace URL override (optional) |
| `workspace_id`, `dataset_id`, `report_id` | The Power BI model. Without `report_id` the measure DAX can come back degraded, and fingerprints then report false changes |
| `tenant_id`, `client_id`, `client_secret`, or `username` / `password` / `access_token` | Power BI login, as for tool 90 |
| `catalog`, `schema_name` | Namespace of the proposal (default: the first monitored view's) |
| `llm_model`, `domain_context`, `naming_config` | Passed to the generator for the re-translation |
| `llm_compare_legacy` | For views deployed before fingerprinting, ask an LLM whether today's DAX still matches the deployed SQL (costs tokens; default `true`) |
| `apply_suspected_changes` | Also patch measures the LLM only suspects changed. Default: show them, do not apply. Set `false` in the task form and no argument can change it |
| `semantic_snapshot_table`, `semantic_baseline`, `report_scope`, `semantic_ignore`, `scope_review_choices`, `semantic_proposals` | The semantic sync: table, column, relationship, Power Query, RLS and page changes between two snapshots of the model |

## Output

- `summary`: counts per status, plus `measures_added`, `measures_updated` and `untranslated`.
- `views`: per view, the baseline YAML, the proposed YAML, the changes and each measure with its status and note.
- `yaml` and `deploy_ddl`: the proposal for the views that changed. The Metric View Deployer (tool 88) reads `yaml`.
- `unassigned` and `warnings`.

## Notes

- The tool deploys nothing. Review the proposal, then deploy it with the "5 · Deploy Metric Views" crew.
- A changed measure that the generator cannot translate stays as it is, with the reason in its note.

## See also

- [From generated to production-ready metric views](./ucmv-production-readiness.md)
- [Tool 86 - UC Metric View generator](./tool-86-uc-metric-view-generator.md)
- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md)
- [Tool 90 - pipeline config generator](./tool-90-pipeline-config-generator.md)

Back to the [Power BI integration hub](./README.md).
