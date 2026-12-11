# Report rebind investigation

> [!NOTE]
> **Status: internal / proposal.** An investigation, not a feature. Nothing described here is built, and nothing was run against a Power BI tenant or a Databricks workspace.

Can Kasal point a customer's existing Power BI report at the semantic model that Databricks publishes from a metric view, so that users keep their report and its links? This page records what a rebind needs, what Kasal already has, the risks, and a recommendation. It is for the maintainers who decide whether to build it.

- [Short answer](#short-answer)
- [How statements are marked](#how-statements-are-marked)
- [What a rebind needs](#what-a-rebind-needs)
- [What Kasal can already supply](#what-kasal-can-already-supply)
- [Feasibility](#feasibility)
- [Risks](#risks)
- [Open questions](#open-questions)
- [Recommendation](#recommendation)

---

## Short answer

Changing the binding is one documented call. Keeping the report working is the hard part: the published semantic model has one table per metric view with the metric view's field names, while the existing report addresses the tables and names of the old model. A rebind without rewriting the report's field references leaves most visuals broken. Kasal holds most of the data needed to do that rewrite, and none of the code that writes to Power BI.

## How statements are marked

Every statement about an external API or product carries one of two marks:

- **Verified** means the statement was read in the vendor's public documentation on 2026-12-07. It was not tested.
- **Unverified** means it comes from memory, from inference, or from Kasal's own code comments, and was not found in the documentation that was read.

## What a rebind needs

### Change the binding

Microsoft documents two public ways to change which semantic model a report uses. The following table compares them:

| Item | Rebind Report In Group (Power BI REST API) | Update Report Definition (Fabric REST API) |
|------|--------------------------------------------|--------------------------------------------|
| Call | `POST` on `groups/{groupId}/reports/{reportId}/Rebind` with `datasetId` in the body (verified) | `POST` on `workspaces/{workspaceId}/reports/{reportId}/updateDefinition` with the definition parts, base64 encoded (verified) |
| Where the target goes | The `datasetId` field (verified) | `datasetReference.byConnection.connectionString` in the part `definition.pbir`; through the REST API only `semanticmodelid=<id>` is needed (verified) |
| Scope | `Report.ReadWrite.All` (verified) | `Report.ReadWrite.All` or `Item.ReadWrite.All` (verified) |
| Permissions | Write on the report and Build on the target semantic model (verified) | Read and write on the report (verified). Build on the target model is not stated on the page (unverified) |
| Identities | The page states only that a service principal profile can call it (verified). Whether a plain service principal can is unverified | User, service principal and managed identity (verified) |
| Behavior | Returns 200. A target in another workspace creates a shared dataset in the report's workspace. A report with a live connection loses it and gets a direct binding. Paginated reports are not supported (all verified) | Overrides the definition. Long-running: 200, or 202 with an operation to poll. Does not change the sensitivity label (all verified) |
| Changes the report's content | No, only the binding (unverified, inferred from the request having no other field) | Yes, whatever parts are sent (verified) |

### Keep the visuals working

The report format matters as much as the binding:

- A report definition in the PBIR format is a folder `definition/` with one `visual.json` per visual, one `page.json` per page, bookmarks and `report.json`. Each file has a public JSON schema, and Microsoft describes the format as open to changes from other applications (verified).
- PBIR is generally available and the default format, and the Fabric REST API exports report definitions as PBIR (verified).
- A visual names the fields it shows by table and field name (unverified against the schema; this is the shape Kasal's readers parse today, see [What Kasal can already supply](#what-kasal-can-already-supply)).

The published model does not look like the model the report was built on. According to the Databricks documentation for publishing metric views to Power BI (Beta):

- Each metric view becomes one table with the metric view's name (verified).
- Dimensions become columns of that table and keep their names, including dimensions that come from a joined table. No relationships are created (verified).
- Measures become DAX measures with the metric view's measure names. A `display_name` is stored as an annotation and is not shown in Power BI (verified).
- Some measures and dimensions are dropped when publishing, for example a measure that reads a column not declared as a dimension (verified).

So a rebind needs, per field the report uses, the field's new table and name, and a rewrite of every reference to it: in visuals, in filters on the visual, page and report level, in bookmarks, and in report-level measures (`reportExtensions.json`).

## What Kasal can already supply

The following table lists what a rebind needs and the code that already provides it:

| Need | What Kasal has | Where |
|------|----------------|-------|
| The report bound to a semantic model | Finds the report ID from the admin scan result, or from the workspace's report list | `services/powerbi/report_discovery.py` |
| The report definition as PBIR parts | Calls `getDefinition` with `format=PBIR`, follows the long-running operation, and reads the parts | `services/powerbi/fabric_definition.py` |
| Reports the service cannot convert to PBIR | Converts the legacy `report.json` to PBIR parts locally. The conversion covers what the readers need (pages, visuals, fields, filters, bookmarks), not layout, themes or resources | `services/powerbi/legacy_report.py` |
| Which fields each visual and filter uses | An index of pages and visuals per field | `services/powerbi/visual_usage.py` |
| Old measure name to metric view measure name | The `PBI: <original name>` tag in each measure comment, the naming rule, and the `display_name` | `services/tools/metric_view_utils/drift/matcher.py` |
| Old column to metric view dimension | The visual-to-metric-view mapping of the dashboard path | `services/tools/pbi_visual_ucmv_mapper_tool.py` |
| What was deployed, and whether it still matches | The deployer's `verify`, including `external_additive_change` | [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md) |

What Kasal does not have:

- **A write path to Power BI.** Every call the three report modules make reads. The app registrations described in the [authentication setup](./01-authentication-setup.md) do not include `Report.ReadWrite.All`.
- **The ID of the published semantic model.** Publishing happens outside Kasal, so the ID has to be supplied by the user or looked up by name.
- **A writer for PBIR.** The readers decode parts; nothing encodes changed parts back.
- **A complete definition for legacy reports.** The local conversion drops layout and themes, so its output must never be written back as the report.

## Feasibility

- **Rebind only (one call): feasible and small, and not useful on its own.** It works as intended only when the published model's table and field names equal the old model's, which the single-table shape rules out for any model with more than one table.
- **Rebind with rewritten field references: feasible for PBIR reports, medium effort.** The steps are: read the definition, map each field reference, rewrite the parts, set `definition.pbir`, and send everything with `updateDefinition`. The mapping is the larger half and Kasal has most of it.
- **Reports the service cannot export as PBIR: not feasible through this route.** Kasal's local conversion is lossy by design.
- **Fields with no counterpart: not automatable.** Untranslated measures, measures the publish step drops, calculated columns that did not become dimensions, hierarchies, field parameters and calculation groups have nothing to be rewritten to. They need a decision per report.

## Risks

- **Field and measure name mismatches.** The old report says table `Sales`, measure `Total Revenue`; the published model says table `fact_sales`, measure `total_revenue`. A reference that is not rewritten produces a broken visual. Whether the rebind call itself rejects such a report is unverified; the documentation does not mention any validation.
- **Visuals bound to removed fields.** A visual that uses a measure Kasal could not translate, or one the publish step dropped, cannot be repaired by renaming. The same holds for slicers and filters on such fields, and for bookmarks that capture them.
- **Same name, different number.** A measure that reconciles below the bar keeps its name and shows other values. A rebind makes the report look finished while it is wrong. A rebind must therefore depend on the reconciliation result, not only on names.
- **Relationships and cross-filtering.** The published model has no relationships. Visuals that rely on filter propagation between tables of the old model may behave differently even when every field resolves (unverified).
- **Stored data values.** PBIR files can hold data values, such as a filter on a company name (verified). A rewrite must keep them, and they must not end up in logs or run records.
- **Permissions.** The caller needs write on the report and Build on the target model (verified for the rebind call), plus a scope Kasal does not request today. Asking a customer for a write scope on their reports changes what Kasal is able to break.
- **Rollback.** No documented undo was found for either call (unverified that none exists). A rollback therefore means writing back the definition that was read before the change, and a legacy report read through the local conversion cannot be restored that way. Rebinding back to the old model restores the report only if its content was not rewritten.
- **Things attached to the report.** What happens to subscriptions, dashboard tiles pinned from the report, apps and the lineage view after a rebind is unverified.
- **Beta target.** The publish feature is in Beta (verified). The shape of the published model can change, and with it every mapping rule.

## Open questions

1. Does Rebind Report In Group succeed when the report references fields the target model lacks, and what does the report show afterwards?
2. Can a plain service principal call it, or only a user and a service principal profile?
3. Does `updateDefinition` accept a subset of parts, or must the full definition be sent? The page says it overrides the definition.
4. Is a semantic model published by Databricks a valid rebind target for a report in another workspace, and which identity has Build on it?
5. Does a copy of the report help? A clone call for reports exists in the Power BI REST API (unverified, not read for this note). Working on a copy would leave the original untouched, but users' links point at the original.
6. What share of real reports export as PBIR, and what share fall back to the legacy shape?
7. How does the publish step name things Kasal cannot see in the YAML, for example a dimension the product adds before publishing? The deployer reports such additions as `external_additive_change`.

## Recommendation

Do not build an in-place rebind now. Build it in two steps, each with its own decision:

1. **A read-only rebind readiness report.** For one report and its published metric views, list every field reference with its outcome: maps to a published field, maps but the measure is below the reconciliation bar, or has no counterpart. It needs no new permission and no write path, it reuses the report readers and the measure matching, and it answers for each customer report whether a rebind is worth attempting.
2. **A rebind on a copy first, behind a setting and a human approval.** Only for reports that export as PBIR and whose readiness report shows no reference without a counterpart. Write to a copy of the report, let the customer compare it with the original, and only then repeat the change on the original, with the definition that was read kept as the restore point. Decide this step after questions 1 to 5 have been answered on a test tenant.

A plain rebind call without the rewrite should not be offered at all: it would report success and leave a broken report.

## Related

- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md)
- [Tool 78 - report references](./tool-78-report-references.md)
- [Thin reports and source resolution](./thin-report-and-source-resolution.md)
- [Authentication setup](./01-authentication-setup.md)

Back to the [Power BI integration hub](./README.md).
