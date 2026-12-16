# Tool 77 - field parameters and calculation groups

**What it is:** Extracts Field Parameters and Calculation Groups from Microsoft Fabric semantic models and generates Unity Catalog SQL views and metadata tables that replicate the same dynamic switching behavior.

---

## Why it exists

Field Parameters and Calculation Groups are advanced Fabric features:
- **Field Parameters** let report users switch between measures dynamically (e.g. show Revenue, Profit, or Units Sold in the same chart)
- **Calculation Groups** provide reusable time intelligence patterns (YTD, Prior Year, YoY%) applied across many measures

Neither has a direct equivalent in Unity Catalog. This tool creates SQL UNION views that approximate the same functionality.

## What problem it solves

- **Feature parity:** Customers who rely heavily on Field Parameters need an equivalent in the migrated layer
- **Documentation:** Even if the exact behavior can't be replicated, documenting which measures participate in which parameter helps SAs plan the migration
- **Time intelligence migration:** Calculation Groups are often the only place where YTD/Prior Year logic lives, and this tool extracts and converts it

---

## Fabric-only requirement

Same as Tool 76: requires Microsoft Fabric workspace and TMDL format.
Classic Power BI Service workspaces are not supported.

---

## Microsoft API reference

Uses: `GET /groups/{groupId}/items/{itemId}/getDefinition` (Fabric REST API)
Docs: [Fabric - Get Item Definition](https://learn.microsoft.com/en-us/rest/api/fabric/core/items/get-item-definition)

---

## Authentication

**Non-Admin SP** with `SemanticModel.ReadWrite.All` permission.
See [Authentication Setup](./01-authentication-setup.md).

---

## Configuration

| Parameter | Required | Description |
|-----------|----------|-------------|
| `workspace_id` | Yes | Fabric Workspace GUID |
| `dataset_id` | Yes | Semantic Model GUID |
| `tenant_id` | Yes | Azure AD tenant ID |
| `client_id` | Yes | SP client ID |
| `client_secret` | Yes | SP client secret |
| `target_catalog` | No | Target UC catalog (default: `main`) |
| `target_schema` | No | Target UC schema (default: `default`) |
| `output_format` | No | `markdown`, `json`, or `sql` (default: `markdown`) |
| `include_metadata_tables` | No | Generate metadata table DDL (default: `true`) |
| `include_sql_translation` | No | Add SQL equivalents of the calculation items (default: `true`) |

`workspace_id`, `dataset_id` and the credentials come only from this configuration; the agent cannot change them. `target_catalog`, `target_schema`, `output_format`, `include_metadata_tables` and `include_sql_translation` can also be passed by the agent in a call. A value the agent passes wins over the configured one, and the configured one wins over the default. See [Arguments and configuration](../TOOLS.md#arguments-and-configuration-which-value-a-call-uses).

The tool reads TMDL expressions written between three backticks (Fabric writes multi-line expressions that way), so a field parameter whose `source` is fenced is found, and calculation item expressions come out without the fence.

---

## Example crew

```json
{
  "name": "PBI Field Parameters Migration",
  "tasks": [{
    "name": "Extract field parameters and calculation groups",
    "description": "Extract Field Parameters and Calculation Groups and generate SQL equivalents",
    "tool_ids": [77],
    "tool_config": {
      "77": {
        "workspace_id": "{fabric_workspace_id}",
        "dataset_id": "{semantic_model_id}",
        "tenant_id": "{tenant_id}",
        "client_id": "{client_id}",
        "client_secret": "{client_secret}",
        "target_catalog": "my_catalog",
        "target_schema": "metrics",
        "output_format": "sql"
      }
    }
  }]
}
```

---

## Example output

```sql
-- Field Parameter: Measure Selector
CREATE OR REPLACE VIEW my_catalog.metrics.vw_field_param_measure_selector AS
SELECT 'Revenue' AS metric_name, SUM(amount) AS metric_value FROM my_catalog.raw.fact_sales
UNION ALL
SELECT 'Profit' AS metric_name, SUM(profit) AS metric_value FROM my_catalog.raw.fact_sales
UNION ALL
SELECT 'Units Sold' AS metric_name, SUM(quantity) AS metric_value FROM my_catalog.raw.fact_sales;

-- Calculation Group: Time Intelligence
CREATE OR REPLACE VIEW my_catalog.metrics.vw_time_intelligence AS
SELECT 'Current' AS period, SUM(amount) AS value FROM my_catalog.raw.fact_sales
UNION ALL
SELECT 'YTD' AS period,
  SUM(SUM(amount)) OVER (PARTITION BY year ORDER BY month ROWS UNBOUNDED PRECEDING) AS value
FROM my_catalog.raw.fact_sales
UNION ALL
SELECT 'Prior Year' AS period, SUM(amount) AS value
FROM my_catalog.raw.fact_sales WHERE year = YEAR(CURRENT_DATE) - 1;
```

---

## Notes

- Not part of the core UCMV pipeline; run alongside it when the customer has Field Parameters or Calculation Groups
- The SQL equivalents approximate the behavior but don't replicate the interactive switching (that's a frontend/BI tool concern)
- Very complex NAMEOF() and SELECTEDMEASURE() patterns may need manual refinement

## See also

- [Power BI integration hub](./README.md)
- [Authentication and service principal setup](./01-authentication-setup.md)
- [Tool 76 - hierarchies tool](./tool-76-hierarchies.md)
- [Tool 78 - report references tool](./tool-78-report-references.md)
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md)

Back to the [Power BI integration hub](./README.md).
