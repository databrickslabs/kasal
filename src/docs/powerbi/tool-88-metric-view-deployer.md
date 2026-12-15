# Tool 88 - metric view deployer

**What it is:** Lists or deploys the UC Metric View YAML output from Tool 86 to a Databricks workspace. With `dry_run: true` nothing is sent to Databricks. A tool with no `dry_run` setting deploys for real, and the tool's seeded configuration has `dry_run: false`, so set `dry_run: true` yourself when you want a dry run.

---

## Why it exists

Tool 86 generates the YAML and SQL. Tool 88 is the "last mile": it takes that output and either lists what it would create (dry run) or executes the `CREATE METRIC VIEW` statements in Databricks. A dry run gives the SA and customer an opportunity to review the list of views and their target names before anything is deployed.

## What problem it solves

- **Safe deployment:** A configured `dry_run: true` is a lock: the tool stays a dry run whatever the agent passes when it calls the tool
- **Checks on a real deploy:** Scans each YAML for dangerous SQL patterns before executing, and after each deploy confirms that the view exposes its declared measures
- **Incremental updates:** Handles `409 Conflict` (metric view already exists) with an update flow
- **Per-view status:** Reports `validated` (dry run), `deployed`, `deployed_incomplete`, `deployed_grants_incomplete`, `needs_decision`, `skipped` or `error` per metric view
- **Dimensions added outside Kasal:** `verify` reports a deployed view that is the YAML plus added dimensions as `external_additive_change`, not as a difference, and a redeploy keeps those dimensions unless you say otherwise. See [Dimensions added outside Kasal](#dimensions-added-outside-kasal)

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
| `external_dimensions` | No | `keep` | Tool configuration only. What a redeploy does with dimensions that only the deployed view has: `keep`, `overwrite` or `ask`. Any other value is an error and nothing runs |
| `source_layer_ddl_json` | No | - | The source-layer views the metric views read: the generator's `source_layer_ddl` as JSON, `{table: {"ddl": ...}}`. Created before the metric views, in dependency order. Not needed in a flow (the generator's answer is read when its read mode is on). See [Source layer](#source-layer) |
| `publish_handoff` | No | `false` | Tool configuration only. `true`: add the section `power_bi_publish_handoff` to the result of a real deploy. Guidance only, Kasal calls nothing |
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

## Dimensions added outside Kasal

A deployed metric view can gain dimensions that the YAML does not have, for example when another tool runs `ALTER VIEW` on it to expose a column that a measure reads. Nothing Kasal wrote has changed, so the deployer treats this case apart from a real difference.

### What verify reports

`mode: verify` compares the deployed definition with the YAML field by field, as before. The status of a view is `external_additive_change` when every difference is a dimension that only the deployed view has. That means all of the following hold:

- No measure was added, changed or removed.
- No dimension of the YAML was removed, renamed or changed in `expr`, `comment`, `display_name`, `format`, `synonyms` or `window`.
- `source`, `joins`, `filter`, `parameters` and `materialization` are equal. A `materialization` block that somebody added to the deployed view is a difference, so such a view is `differs` even when dimensions were added too.

The result carries the added names in `added_dimensions`, and the summary counts the view under `external_additive_change`. Any other difference stays `differs`, including an added dimension that comes with a changed measure and a dimension whose name differs only in case.

The following example shows the result for one view:

```json
{
  "status": "external_additive_change",
  "view_fqn": "my_catalog.metrics.fact_sales",
  "verified": false,
  "difference_count": 1,
  "differences": ["dimension customer_segment (only deployed)"],
  "added_dimensions": ["customer_segment"]
}
```

### What a redeploy does

`CREATE OR REPLACE VIEW` replaces the whole definition, so it would delete every dimension the YAML does not name. Before the statement the deployer therefore reads the deployed definition and applies `external_dimensions` to the dimensions that only the deployed view has. The following table lists the three values:

| Value | What happens | Status of the view |
|-------|--------------|--------------------|
| `keep` (default) | The dimensions are appended to the YAML that is deployed, as the deployed view defines them. Every other line of the YAML stays as it is | `deployed` |
| `overwrite` | The YAML is deployed as it is. The result names the dimensions the redeploy removed | `deployed` |
| `ask` | The view is left as it is. The result lists it under `decisions_needed` with the dimensions and the two choices | `needs_decision` |

Each view with such dimensions carries an `external_dimensions` section in its result: `policy`, `dimensions`, `action` (`kept`, `overwritten` or `none`), `kept` and, where they apply, `collisions`.

Rules that are easy to miss:

- **The setting is configuration only.** An agent cannot pass it, so an agent cannot turn `ask` or `keep` into `overwrite`.
- **A dry run reads nothing.** With `dry_run: true` no statement is sent, whatever `external_dimensions` says. The result of each view carries `"external_dimensions": {"policy": "<value>", "checked": false}`. Run `mode: verify` to see the added dimensions without deploying.
- **The YAML wins a name.** A deployed-only dimension whose name the YAML already uses for another column when case is ignored (a dimension `Fiscal_Year` or a measure `fiscal_year` against a deployed `fiscal_year`) is not kept and is listed under `collisions`. A dimension the YAML now defines under exactly the same name is deployed as the YAML has it.
- **`provenance` says how sure the deployer is.** The deployer keeps no record of what it deployed earlier. `external_additive_change` means the deployed view was this YAML plus the dimensions. `unproven` means the YAML also differs elsewhere, so a dimension may have been added outside Kasal or may come from an earlier YAML that this one dropped. Both are kept under `keep`.
- **A kept dimension can make the statement fail**, for example when it reads a join the new YAML no longer has. The view then stays as it was, and the error names the kept dimensions. Set `overwrite` to deploy without them.
- **Only dimensions are kept.** A redeploy replaces everything else the deployed view has and the YAML does not, including a `materialization` block added outside Kasal. `verify` names such a block before you deploy, and the redeploy reports `provenance: unproven`.
- **`ask` reads the view, a dry run does not.** A real run with `ask` sends `CREATE SCHEMA IF NOT EXISTS` and one `DESCRIBE`, and nothing that changes the view.
- **The `yaml` key of the result stays Kasal's YAML.** The kept dimensions are in the deployed view, not in the YAML handed to the next step, so a later `verify` reports the view as `external_additive_change` again.

### Use ask with an approval gate

`ask` does not open a gate of its own. In a flow, put an approval gate on the connection after the deploy step: the run waits there, and the reviewer sees `decisions_needed` in the step's output. To answer, set `external_dimensions` to `keep` or `overwrite` in the tool's configuration and run the deploy again. To require a person's approval before the tool is called at all, set `requires_approval: true` on the tool in the teamspace's tool configuration.

### What was tested on a real workspace

On 2026-12-07 the behavior above was run against a real Databricks workspace: a serverless SQL warehouse, Unity Catalog, metric views on the `samples.tpch` tables in YAML version 1.1 (the version the generator writes), one of them with a join. The deployer ran through the headless SDK, and the change from outside was an `ALTER VIEW ... AS $$ ... $$` sent with the Databricks CLI.

The following table lists what the workspace answered:

| Step | Result |
|------|--------|
| Deploy, then `verify` and `check` | `deployed`, `verified`, every measure `ok` |
| `ALTER VIEW` from outside adds two dimensions, then `verify` with the original YAML | `external_additive_change` with both names |
| Redeploy with `keep` | Both dimensions are in the view afterwards, with their `comment`, `display_name`, `format`, `synonyms` and a multi-line `expr`, and a query that groups by them returns rows |
| Redeploy with `overwrite` | The dimensions are gone and the result names them |
| Redeploy with `ask` | `needs_decision`, the view listed under `decisions_needed`, the view unchanged |
| `dry_run: true` with each of the three values | No statement reached the warehouse (its query history shows none) and the view is unchanged |
| A change from outside that also changes a measure, or removes a dimension | `differs` |
| A change from outside that adds dimensions and a `materialization` block | `differs`. The first version reported `external_additive_change` here; this run found it |
| The YAML gains a dimension `Clerk` while the view has an added `clerk` | `clerk` under `collisions`, the YAML's `Clerk` deployed, the other added dimension kept |
| A kept dimension reads a column the new source no longer has | `error` with the warehouse's `UNRESOLVED_COLUMN` message, the kept names, and the view unchanged |
| `publish_handoff: true` | Both views under `ready`; the warehouse received the same statements as a deploy without it |

Three things about the platform were observed in the same run:

- **The warehouse does not return the text it was given.** `view_text` in `DESCRIBE TABLE EXTENDED ... AS JSON` starts at `version:` and is the definition written again: YAML comments are gone, `version: '1.1'` is `version: 1.1`, a one-line block scalar is a quoted string, an expression with a comma is double-quoted, items are separated by a blank line, and a materialization schedule is in upper case. The deployer compares parsed values, so none of this shows as a difference.
- **Two names that differ only in case cannot be in one view.** The warehouse refuses the statement ("Measure and dimension names must be unique"). A collision therefore only arises when the YAML gains a name, as in the table.
- **A missing view answers `TABLE_OR_VIEW_NOT_FOUND`**, which the deployer reads as a first deploy. The extra `DESCRIBE` before each deploy is one statement per view; it ran for 0.15 to 0.19 seconds on the warehouse, and the next statement started about one second after it.

Not tested: what the product's own "Fix and publish" writes when it publishes a metric view to Power BI. Only a simulated `ALTER VIEW` was run, so whether the product adds anything besides dimensions, or adds them in another way, is not known. Also not tested: grants on the redeployed view (the views had no direct grants), a classic SQL warehouse, and a view with a `window` measure.

## Hand off to Power BI publishing

Databricks can publish a metric view to Power BI as a semantic model (Beta at the time of writing). With `publish_handoff: true` a real deploy adds the section `power_bi_publish_handoff` to its result. The section lists the deployed views and tells the user what to do next.

This step is guidance only. The public documentation of the feature, read on 2026-12-07, describes publishing from the workspace and through a Power BI task in a job. It names no REST API, CLI or SDK call for it, so Kasal calls nothing and publishes nothing.

The section contains the following fields:

| Field | Content |
|-------|---------|
| `ready` | Full names of the views with status `deployed` and at least one dimension |
| `not_ready` | The other views with the reason: their status, or that the view has no dimension |
| `shared_measure_names` | Measure names that more than one ready view has. Only present when there are any |
| `next_step` | Where the publish feature is, in words: the preview a workspace admin turns on, then publishing from Databricks to the Power BI service with the metric view or its schema selected, or a Power BI task in a job |
| `after_publishing` | That added dimensions show up as `external_additive_change` and survive a redeploy |

The two checks (`no dimension`, shared measure names) are requirements the public documentation states and that can be read from the YAML alone. The product applies further rules when it publishes, for example it drops measures that read a column not declared as a dimension. A dry run has no handoff section.

## Source layer

In read mode (`read_from_source_layer`) each metric view reads a view of its Power BI table, built from the table's Power Query. The generator emits those views as `source_layer_ddl`. Before this section existed, only the reconciliation loop created them: a plain `generate` then `deploy` refused every metric view that read a missing view.

**Where the DDL comes from.** Two ways, in this order:

- `source_layer_ddl_json`, the deployer's input. The headless scaffold passes `${output:generate/source_layer_ddl.json}`, which the generate run writes: the DDL when the metric views read the layer, `{}` otherwise.
- In a flow, the generator's answer in `ucmv_output`, when its `source_layer_read_mode` is `true`.

With no DDL, or with `{}`, the deployer does what it did before: it creates the metric views and nothing else. The result then has no `source_layer` section.

**What it does.** Before the first metric view:

- Each statement is checked first. It must be one `CREATE [OR REPLACE] [MATERIALIZED] VIEW` of a name, with no other statement, `DROP`, `DELETE`, `INSERT`, `UPDATE`, `MERGE`, `GRANT`, `REVOKE`, `ALTER` or similar in it. A statement that fails is not sent, and is reported as `not sent: ...`.
- The schema is created once (`CREATE SCHEMA IF NOT EXISTS`), then the views run in dependency order through the same session, authentication and host check as the metric views. A view that fails does not stop the others.
- The views are created level by level: a view waits for every view it reads, and the views of one level, which read none of each other, are created four at a time (`source_layer_concurrency` of the deploy settings, 1 to 8; 1 creates them one by one). A materialized view takes the warehouse 30 to 40 seconds, so 49 views one by one took about 30 minutes; the scaffold's `deploy` run has 120 minutes. The result lists the views in dependency order, and the log counts each one as it is created.
- `catalog_remap` applies to the DDL as well as to the YAML, so the layer and the metric views name the same catalogs.
- The layer is created only when at least one metric view is to be deployed (a view held back by the reconciliation gate does not cause it).

**The result.** The deploy result gains `source_layer`:

```json
{
  "dry_run": false,
  "views": {
    "Dim": {"status": "deployed", "view_name": "my_catalog.metrics.src_dim"},
    "Fact": {"status": "error", "view_name": "my_catalog.metrics.src_fact", "message": "[UNRESOLVED_COLUMN] ..."}
  }
}
```

Statuses: `deployed`, `validated` (dry run), `error`, `not_created`. A dry run lists the views it would create and sends nothing (no session is opened). A view that could not be created is also named on each metric view that reads it:

```json
"region": {"status": "error", "source_layer_failed": {"my_catalog.metrics.src_dim": "[UNRESOLVED_COLUMN] ..."}}
```

The metric view is still deployed. It fails there, or it succeeds on a view that an earlier run created.

**Limits.** The DDL carries the full names of its views. The schema is ensured only for the deployer's `catalog` and `schema_name`, so a layer whose views target another schema needs that schema to exist already; the view then fails with the warehouse's message. Materialized views are re-created on each deploy, which is a full refresh. The path is covered by unit tests with a mocked SQL runner. It has not been run against a live warehouse.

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
