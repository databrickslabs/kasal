# Tool 88 - metric view deployer

**What it is:** Lists or deploys the UC Metric View YAML output from Tool 86 to a Databricks workspace. With `dry_run: true` nothing is sent to Databricks. A tool with no `dry_run` setting deploys for real, and the tool's seeded configuration has `dry_run: false`, so set `dry_run: true` yourself when you want a dry run.

---

## Why it exists

Tool 86 generates the YAML and SQL. Tool 88 is the "last mile": it takes that output and either lists what it would create (dry run) or executes the `CREATE METRIC VIEW` statements in Databricks. A dry run gives the SA and customer an opportunity to review the list of views and their target names before anything is deployed.

## What problem it solves

- **Safe deployment:** A configured `dry_run: true` is a lock: the tool stays a dry run whatever the agent passes when it calls the tool
- **Checks on a real deploy:** Scans each YAML for dangerous SQL patterns before executing, and after each deploy confirms that the view exposes its declared measures
- **Incremental updates:** Handles `409 Conflict` (metric view already exists) with an update flow
- **Per-view status:** Reports `validated` (dry run), `deployed`, `deployed_incomplete`, `deployed_grants_incomplete`, `skipped` or `error` per metric view

---

## How it works

```text
Input: yaml_specs_json + sql_specs_json (from Tool 86 output)
    |
    v
If dry_run=true (in the tool's configuration OR passed by the agent):
  No SQL and no Databricks API call
  Return: per metric view the status "validated", the target view name and the YAML line count
    |
    v
If dry_run=false:
  Execute CREATE METRIC VIEW SQL via Databricks SQL Statement API
  Handle 409 Conflict, attempt UPDATE METRIC VIEW
  Return: deployment status per metric view
```

---

## Security

- **SSRF prevention:** `databricks_host` must end in `.cloud.databricks.com`, `.azuredatabricks.net`, `.gcp.databricks.com`, `.databricksapps.com`, or `.databricks.azure.cn`
- **Dangerous SQL detection:** Scans YAML for `DROP`, `TRUNCATE`, `DELETE` patterns before executing
- **Dry-run lock:** the run is a dry run when either the tool's configuration or the agent's call says `dry_run: true`. A configured `dry_run: true` therefore cannot be turned off by the agent. With no `dry_run` configured and none passed, the tool deploys

---

## Configuration

| Parameter | Required | Default | Description |
|-----------|----------|---------|-------------|
| `yaml_specs_json` | Yes | - | YAML specs from Tool 86 output |
| `sql_specs_json` | Yes | - | SQL specs from Tool 86 output |
| `catalog` | No | `main` | Target catalog |
| `schema_name` | No | `default` | Target schema |
| `dry_run` | No | `false` (the seeded tool configuration; a tool with no setting also deploys) | `true`: send nothing, list the views and their target names. A configured `true` cannot be overridden by the agent |
| `databricks_host` | Deploy only | - | Workspace URL (e.g. `https://xyz.cloud.databricks.com`) |
| `databricks_token` | Deploy only | - | PAT token for deployment |
| `warehouse_id` | Deploy only | - | SQL warehouse ID |
| `preserve_grants` | No | `true` | Read the grants before a replace and re-apply them; fails closed if they cannot be read |
| `mode` | No | `deploy` | `verify`: compare each deployed definition with the YAML; `check`: run every measure once. Both read-only |
| `group_by`, `timing`, `slow_threshold_s` | No | - | `check` only: group the test query, measure duration, flag slow measures |
| `min_reconciled_pct` | No | - | Tool configuration only (not an argument an agent can pass). Deploy only the views that were compared with Power BI and reached this share of matching cells; the others are reported as skipped with the reason. Needs a verify-numbers output as input; without one every view is held back |
| `flag_unreconciled_measures` | No | `false` | Tool configuration only. Add a note to the comment of every measure that is below the review bar or was not compared, e.g. `[Not reconciled with Power BI: 66.7 % of cells match]` |

---

## Example crew

```json
{
  "name": "UCMV Validation and Deploy",
  "tasks": [
    {
      "name": "Validate metric views (dry run)",
      "description": "Validate the generated UC Metric View YAML and SQL without deploying",
      "tool_ids": [88],
      "tool_config": {
        "88": {
          "dry_run": true,
          "catalog": "my_catalog",
          "schema_name": "metrics"
        }
      }
    }
  ]
}
```

For live deployment (after customer approval):

```json
{
  "tool_config": {
    "88": {
      "dry_run": false,
      "catalog": "my_catalog",
      "schema_name": "metrics",
      "databricks_host": "https://xyz.cloud.databricks.com",
      "databricks_token": "{databricks_pat}",
      "warehouse_id": "{warehouse_id}"
    }
  }
}
```

---

## Example output (dry run)

```json
{
  "deployment_results": {
    "fact_sales": {
      "status": "validated",
      "view_name": "my_catalog.metrics.fact_sales_uc_metric_view",
      "yaml_lines": 42,
      "dry_run": true
    },
    "fact_hr": {
      "status": "validated",
      "view_name": "my_catalog.metrics.fact_hr_uc_metric_view",
      "yaml_lines": 31,
      "dry_run": true
    }
  },
  "summary": {
    "total": 2,
    "validated": 2,
    "deployed": 0,
    "deployed_incomplete": 0,
    "deployed_grants_incomplete": 0,
    "skipped": 0,
    "errors": 0,
    "dry_run": true
  }
}
```

---

## After deployment

Verify the deployed metric views with:
```sql
SHOW METRIC VIEWS IN my_catalog.metrics;
SELECT MEASURE(Total_Revenue) FROM my_catalog.metrics.fact_sales_uc_metric_view GROUP BY Region;
```

---

## Notes

- Always run dry-run first and share the validation report with the customer before deploying
- `409 Conflict` responses are handled automatically with an update attempt, so it is safe to re-deploy after config changes
- If a metric view fails to deploy, the others continue; per-view error reporting lets you fix and re-run specific views

## See also

- [Power BI integration hub](./README.md)
- [Tool 86 - UC Metric View generator](./tool-86-uc-metric-view-generator.md)
- [Tool 90 - pipeline config generator](./tool-90-pipeline-config-generator.md)
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md)

Back to the [Power BI integration hub](./README.md).
