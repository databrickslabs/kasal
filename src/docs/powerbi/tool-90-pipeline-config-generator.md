# Tool 90 - pipeline config generator

**What it is:** Calls 4 Power BI APIs directly (no LLM, no intermediation) and produces a complete `pipeline_config.json` with all 26 keys for Tool 86. This is the recommended starting point for a new migration.

---

## Why it exists

The `pipeline_config.json` that Tool 86 needs is complex (26 keys, nested structures, business-domain inputs). Generating it by hand from scratch takes hours. Tool 90 calls the PBI APIs and auto-fills ~70% of the config with real data from the model, leaving only the genuinely ambiguous parts (SWITCH decompositions, filter sets) for the SA to fill manually.

## What problem it solves

- **Config authoring cold start:** Instead of a blank JSON with 26 empty keys, the SA gets a populated draft with real table names, relationship keys, column metadata, and TODO markers
- **Accuracy:** Data comes directly from PBI APIs, with no guessing and no manual lookup of workspace/dataset IDs, column names, or relationship definitions
- **Efficiency:** Typical SA time for config authoring goes from 6+ hours to ~2-3 hours for a first migration

---

## Why two service principals

The 4 APIs Tool 90 calls have different permission requirements:

| API call | SP needed | What it gets |
|----------|-----------|-------------|
| `INFO.VIEW.RELATIONSHIPS()` | Non-Admin SP | Table relationships, used for `join_key_map`, `enrichment_joins` |
| `$SYSTEM.MDSCHEMA_MEASURES` | Non-Admin SP | All measures + DAX, used for `switch_decompositions` skeletons, `filter_sets` |
| Admin Scanner (`/admin/workspaces/scanResult`) | Admin SP | Full schema, used for `column_metadata`, M-Query, hidden flags |
| Report Definition (optional, PBIR) | Non-Admin SP | Visual metadata, used for `measure_metadata`, `dimension_metadata` with synonyms |

You **must** configure both SPs. See [Authentication Setup](./01-authentication-setup.md) for full instructions.

---

## Configuration

| Parameter | Required | Description |
|-----------|----------|-------------|
| `workspace_id` | Yes | Power BI Workspace GUID |
| `dataset_id` | Yes | Semantic Model / Dataset GUID |
| `tenant_id` | Yes | Azure AD Tenant ID (shared by both SPs) |
| `client_id` | Yes | Non-Admin SP Client ID |
| `client_secret` | Yes | Non-Admin SP Client Secret |
| `admin_client_id` | Yes | Admin SP Client ID |
| `admin_client_secret` | Yes | Admin SP Client Secret |
| `report_id` | Recommended | PBIR Report GUID. **Strongly affects measure quality** — the report's visual bindings carry the full measure DAX; without it, measure extraction is degraded (bare column names, ~half the measures translatable). Auto-discovered from `dataset_id` when omitted; the tool warns if none is found. |
| `catalog` | No | Target UC catalog (default: `main`) |
| `schema_name` | No | Target UC schema (default: `default`) |
| `tracked_tables` | No | Small data tables to watch in the semantic sync (comma separated); their rows go into `semantic_snapshot` |
| `confidential_values` | No | Withhold fractional values in the output (see [confidential mode](./ucmv-production-readiness.md#confidential-mode)) |

Besides the config, the output carries `report_scope` (the scope table built from what the report can reach; it needs `report_id` and the Fabric model and report definitions) and `semantic_snapshot` (the baseline for the semantic sync). See [Step 1: scope](./ucmv-production-readiness.md#step-1-scope).

---

## Example crew

```json
{
  "name": "Generate Pipeline Config",
  "tasks": [{
    "name": "Auto-generate UCMV pipeline config",
    "description": "Call Power BI APIs to generate the pipeline_config.json for the UC Metric View Generator",
    "tool_ids": [90],
    "tool_config": {
      "90": {
        "workspace_id": "{workspace_id}",
        "dataset_id": "{dataset_id}",
        "tenant_id": "{tenant_id}",
        "client_id": "{client_id}",
        "client_secret": "{client_secret}",
        "admin_client_id": "{admin_client_id}",
        "admin_client_secret": "{admin_client_secret}",
        "report_id": "{report_id}",
        "catalog": "my_catalog",
        "schema_name": "metrics"
      }
    }
  }]
}
```

---

## What gets auto-filled versus manual (real example: SC Reporting, 471 measures)

| Config key | Auto-fill status | SA action |
|------------|-----------------|-----------|
| `join_key_map` | Auto-filled, 26 entries | Review, trim extras, add composite keys |
| `enrichment_joins` | Auto-filled, 32 entries | Review, pick which need enrichment |
| `column_metadata` | Auto-filled, complete | Review only |
| `parameter_defaults` | Auto-filled, complete | Review only |
| `name_prefixes_to_strip` | Auto-detected | Adjust if needed |
| `dimension_exclusions` | Auto-filled, 1 entry | Verify correct table |
| `measure_metadata` | Auto-filled, 42 tables with synonyms | Review synonyms (if report_id provided) |
| `fact_join_map` | Skeletons only | Fill `grain`, `pivot_col`, `value_col` per table |
| `switch_decompositions` | Empty | Write SQL per SWITCH branch, biggest manual effort |
| `filter_sets` | Empty | Extract filter value lists from DAX/domain knowledge |
| `column_overrides` | Empty | Run Tool 86 first, then fix mismatches |
| `measure_resolutions` | Empty | Map cross-table measure references |
| `mapping_only_tables` | Empty | Specify source tables for pure-mapping fact tables |

Typical result: **11 keys auto-filled, 4 need review, 11 need manual domain knowledge.**

---

## When a Power BI call fails

Every call the tool makes to Power BI and Fabric goes through one retry policy:

| The call ends with | What the tool does |
|---|---|
| HTTP 429 (throttled) | Waits as long as the service asks, else 2, 4, 8, 16 seconds; at most 5 calls and 240 seconds of waiting |
| A timeout, a refused or dropped connection, HTTP 502, 503 or 504 | Tries again after 2 and then 4 seconds: 3 calls in all |
| Any other answer (400, 401, 403, 404, 500) | Does not retry: the same request would get the same answer |

The two query calls (relationships, measures) are then tried once more with the service principal when a service account was rejected, as before.

What a call that still fails means depends on what is built from it:

| Input | When it cannot be read | Why |
|---|---|---|
| Relationships | The tool answers `{"error": "…"}` and generates nothing | Joins, measure allocation and cross-table measures are derived from the relationships, and there is no second source for them. A model that has relationships must not be processed as if it had none. A call that works and returns no rows is a model without relationships, and is not a failure |
| Measures | The measures are taken from the model scan and the failure is a warning. When the scan has none either, the tool answers with an error | Without measures there is nothing to convert |
| Table sources (Power Query) | The Admin Scanner, the Fabric definition and the service-principal retry are tried in turn, each failure a warning. When none of them returns a table, the answer is returned with `"degraded": ["table_sources"]`. A rejected client secret is an error | The three are fallbacks for one another. With no table source at all, the generator would build views only for the tables that hold measures |
| Model definition (TMDL, Fabric `getDefinition`) | Asked up to three times when the failure may pass (HTTP 429 or 5xx, an operation that failed or did not finish, a dropped connection), with a growing wait. When it still fails, the answer is returned with `"degraded": ["model_definition"]` and a warning naming the failure. A definition that is not available at all (HTTP 401/403/404: the workspace is not Fabric-enabled, no permission) is a warning only | The calculated columns, fiscal calendars and measure descriptions come only from it. Before this, a failed call left the config without them and nothing said so (`measures_with_tmdl_description: 0`) |
| Report definition, report discovery, dataset parameters, tracked tables, the enrichment steps | A warning, or a line in `enrichment_log` | They refine the result; the model is complete without them |

The answer therefore always says how complete it is:

- `warnings`: every failed call and fallback, as text.
- `degraded`: the inputs that are missing from this answer although the model has them. An empty list means the extraction is complete.

`summary.dax_degraded` is a different check: it says that most measures came back as a bare column name instead of DAX, and has its own warning.

Run headless, a degraded answer fails the run and its files are withheld; see [warnings and a partial read](../headless-reference.md#warnings-and-a-partial-read). In the UI and in a flow, read `warnings` and `degraded` in the tool's answer before you use the config.

The UC Metric View Generator's own extraction (when it is given a workspace and dataset instead of the config run's files) uses the same retry, and answers with an error when the relationships could not be read and none were handed to it.

---

## Workflow after running Tool 90

1. Download the proposed config from Tool 90 output
2. Open `proposed_pipeline_config.json` in an editor
3. Search for `TODO` markers; these are the gaps
4. Fill `switch_decompositions` first (biggest unlock, since each entry increases translation rate)
5. Run Tool 86, then check `migration_report` for translation rate
6. Iterate: use **Tool 89** (gap analysis) to prioritize which config keys unlock the most additional measures
7. When rate is acceptable, run Tool 88 dry-run, approve, then deploy

See the [end-to-end UCMV migration guide](./ucmv-migration-guide.md) for the full iterative workflow.

---

## Notes

- Run Tool 90 **before** Tools 73/74/75. The config it produces is needed by Tool 86, but Tool 90 itself calls the PBI APIs independently
- If you've already run Tools 73/74/75, use Tool 89 instead; it proposes config from their JSON without additional API calls
- See the [pipeline config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md) for detailed explanations of every config key

## See also

- [Power BI integration hub](./README.md)
- [Authentication and service principal setup](./01-authentication-setup.md)
- [Tool 86 - UC Metric View generator](./tool-86-uc-metric-view-generator.md)
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md)

Back to the [Power BI integration hub](./README.md).
