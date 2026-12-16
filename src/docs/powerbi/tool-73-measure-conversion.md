# Tool 73 - measure conversion pipeline

**What it is:** Extracts DAX measures from a Power BI semantic model and converts them to your chosen output format: Unity Catalog Metrics YAML, Databricks SQL, or DAX (each measure's own expression).

---

## Why it exists

Power BI measures encode business logic (revenue calculations, KPIs, ratios) in DAX. When migrating to Databricks, you need that logic in a format Databricks understands. This tool bridges the gap: it connects live to the Power BI API, pulls all measures, and converts them.

## What problem it solves

- **Migration teams** need measure definitions extracted before they can build UC Metric Views
- **Documentation:** generates a complete inventory of all measures in a model with their SQL equivalents
- **Multi-format output:** same input, different output (UC Metrics, SQL, or just clean DAX for reference)

---

## How it works

```text
Connect to PBI Execute Queries API
  |
  v
Run EVALUATE INFO.MEASURES(): fetch all measures + DAX expressions
  |
  v
Parse DAX patterns (14+ rules) into SQL equivalents
  |
  v
Emit in target format (UC Metrics YAML / SQL / DAX)
```

---

## Microsoft API reference

Uses: `POST /groups/{groupId}/datasets/{datasetId}/executeQueries`
DAX: `EVALUATE INFO.MEASURES()`
Docs: [Datasets - ExecuteQueries](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/execute-queries)

---

## Authentication

**Non-Admin SP** (workspace member), `Dataset.Read.All` permission.
See [Authentication Setup](./01-authentication-setup.md).

---

## Configuration

The tool's Power BI keys carry a `powerbi_` prefix. Keys without it (`workspace_id`, `dataset_id`, `tenant_id`, `target_catalog`, ...) are not read, and the tool then reports that the semantic model and workspace are missing.

| Parameter | Required | Description |
|-----------|----------|-------------|
| `powerbi_group_id` | Yes | Power BI Workspace GUID |
| `powerbi_semantic_model_id` | Yes | Semantic Model / Dataset GUID |
| `powerbi_tenant_id` | Yes (SP or service account) | Azure AD tenant ID |
| `powerbi_client_id` | Yes (SP or service account) | SP client ID |
| `powerbi_client_secret` | SP | SP client secret |
| `powerbi_username` / `powerbi_password` | Service account | Service account credentials |
| `powerbi_access_token` | Alternative | A pre-obtained OAuth token instead of the credentials above |
| `powerbi_auth_method` | No | `service_principal` or `service_account`; detected from the credentials when empty |
| `powerbi_filter_pattern` | No | Regex; only measures whose name matches it are converted |
| `powerbi_include_hidden` | No | Include hidden measures (default: `false`) |
| `powerbi_info_table_name` | No | Name of the Info Measures table (default: `Info Measures`) |
| `inbound_connector` | No | `powerbi` (default) or `yaml` |
| `outbound_format` | No | `dax`, `sql` or `uc_metrics`. The seeded configuration sets `uc_metrics`; when the key is empty the tool uses `dax` |
| `uc_catalog` / `uc_schema` | No | Catalog and schema of the UC Metrics sources (default: `main` / `default`) |
| `sql_dialect` | No | SQL dialect for YAML input (default: `databricks`) |

The credentials are not part of the tool's argument schema, so an agent can neither see nor pass them. The credentials, `powerbi_auth_method`, `powerbi_group_id`, `powerbi_semantic_model_id`, `inbound_connector` and `outbound_format` are locked: once configured, the configured value is used whatever the agent passes. For every other option, a value the agent passes wins over the configured one, and the configured one wins over the default. See [Arguments and configuration](../TOOLS.md#arguments-and-configuration-which-value-a-call-uses). A key configured as empty (`null` or `""`) counts as not configured, so its default applies.

There is no YAML output format: the converters have no YAML emitter.

---

## Example crew

```json
{
  "name": "PBI Measure Extraction",
  "tasks": [{
    "name": "Extract and convert measures",
    "description": "Extract all DAX measures from the Power BI model and convert to UC Metrics YAML",
    "tool_ids": [73],
    "tool_config": {
      "73": {
        "powerbi_group_id": "{workspace_id}",
        "powerbi_semantic_model_id": "{dataset_id}",
        "powerbi_tenant_id": "{tenant_id}",
        "powerbi_client_id": "{client_id}",
        "powerbi_client_secret": "{client_secret}",
        "inbound_connector": "powerbi",
        "outbound_format": "uc_metrics",
        "uc_catalog": "my_catalog",
        "uc_schema": "metrics"
      }
    }
  }]
}
```

---

## Outputs

- **`dax`** (from Power BI): each measure's own DAX expression, as the model defines it, under its Power BI name and with its home table. The tool does not rewrite it, so filters (`CALCULATE`, `KEEPFILTERS`, ...) and compound expressions are kept.
- **`sql`**: one SQL expression per measure, under the measure's Power BI name. A measure the DAX patterns cannot translate is a gap (see the notes).
- **`uc_metrics`**: UC Metrics YAML with one document per source table (documents separated by `---`), because a metric view aggregates one source. Each source is `<uc_catalog>.<uc_schema>.<table>`. A measure name is made identifier-safe (`Sales volume in bottles(M)` becomes `sales_volume_in_bottles_m`), and the Power BI name is kept as a comment under it.

---

## In the UCMV pipeline

Tool 73 is Phase 1 of the full migration. Its output (`measures_json`) feeds directly into:
- **Tool 87** (Measure Allocator: groups measures to fact tables)
- **Tool 86** (UC Metric View Generator: the main pipeline)
- **Tool 89** (Config Generator: proposes the pipeline config)

---

## Notes

- Also supports YAML as inbound format, useful if you already have measure definitions in YAML and want to convert to SQL
- Measures the DAX patterns cannot translate are **gaps**, not output: in SQL output they get `sql: null`, `status: "gap"` and a `gap_reason`; in UC Metrics output they get a `# GAP: <measure>` comment instead of an `expr:`. The tool's answer starts with "Partial conversion: N of M measures were translated" and lists each gap with its reason, so a partial conversion never reads as a complete one
- For the full UCMV pipeline, use this alongside Tool 74 (M-Query) and Tool 75 (Relationships)
- See the [end-to-end UCMV migration guide](./ucmv-migration-guide.md) for the complete flow

## See also

- [Power BI integration hub](./README.md)
- [Authentication and service principal setup](./01-authentication-setup.md)
- [Tool 86 - UC Metric View generator](./tool-86-uc-metric-view-generator.md)
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md)

Back to the [Power BI integration hub](./README.md).
