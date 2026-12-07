# Tool 95 - Databricks Dashboard Creator

**What it is:** Rebuilds a Power BI report as a Databricks AI/BI (Lakeview) dashboard on the deployed metric views, and reports for every visual, bookmark and drill-through page what was rebuilt and what was lost.

It is the last step of the dashboard pipeline: Report References (tool 78) → PBI Visual-UCMV Mapper (tool 94) → Dashboard Creator (tool 95).

---

## What it builds

| Power BI | Dashboard | Where |
|---|---|---|
| Page | Page | `dashboard_creator_utils/build.py` |
| Visual | bar, line, area, pie, scatter, counter or table widget on the metric view (`MEASURE()`) | `visual_types.py`, `widgets.py` |
| Slicer | Filter widget on the page | `filters.py` |
| Bookmark with a filter state | Copy of the page, named after the bookmark, with the filters fixed | `bookmarks.py`, `features.py` |
| Drill-through page | The page, plus a filter widget on the drill-through field | `features.py` |

Bookmarks and drill-through need the **report definition** (see below). Without it the tool builds pages, widgets and slicer filters only, as before.

---

## Options

Set on the tool (its settings, or `kasal.yml`). The first group can also be passed as arguments.

| Option | Default | Meaning |
|---|---|---|
| `visual_mappings_json` | from the flow | Output of tool 94 |
| `dashboard_title`, `catalog`, `schema_name`, `warehouse_id`, `parent_path`, `databricks_host` | | Where the dashboard goes |
| `publish_dashboard` | `true` | Publish after creating |
| `dataset_mode` | `metric_view` | `metric_view`: datasets are the metric views, filters work. `sql`: one grouped SQL dataset per visual, no filters |
| `report_definition_json` | none | The report definition (PBIR parts), see below |
| `bookmark_pages` | `true` | Rebuild bookmarks as filtered page copies |
| `drillthrough_pages` | `true` | Give drill-through pages a filter widget |
| `screenshot_comparison` | `false` | Compare page images, see below |

Configuration only (never an argument an agent fills in):

| Option | Meaning |
|---|---|
| `workspace_id`, `report_id` | The **Power BI** workspace and report (same names as the other Power BI tools) |
| `tenant_id`, `client_id`, `client_secret`, `access_token`, `username`, `password`, `auth_method` | The Power BI identity, as for tool 78 |
| `lakeview_page_images_json` | `{page display name: base64 PNG}` for the screenshot comparison |
| `vision_model` | Model for the screenshot comparison (default `databricks-claude-sonnet-4-5`) |

---

## The report definition

The mapper output holds visuals and slicers. Bookmarks, drill-through bindings and page ids are in the report definition (PBIR: `definition/pages/*/page.json`, `definition/bookmarks/*.bookmark.json`). The tool gets it in one of two ways:

1. **`report_definition_json`**: the reply of Fabric's `getDefinition` (`{"definition": {"parts": [...]}}`), a list of parts, or a decoded `{path: content}` map.
2. **Fetched from Fabric**, when no definition is passed and a Power BI identity, `workspace_id` and `report_id` are configured. A legacy `report.json` is converted to PBIR parts first.

The output says which one was used, or why there is none (`report_definition`). A failed fetch does not fail the run.

---

## Bookmarks

The dashboard JSON this tool emits has pages, datasets and widgets. It has no saved-view object. So a bookmark that carries a filter state becomes **a copy of its page, named after the bookmark**.

On the copy every widget reads its own SQL dataset, grouped as the visual is, with the bookmark's filters in the `WHERE` clause:

```sql
SELECT `region`, MEASURE(`revenue`) AS `revenue`
FROM `main`.`sales`.`ucm_orders`
WHERE `year` >= 2024 AND `region` IN ('West')
GROUP BY ALL
```

The metric view still evaluates the measures, under the filter. A widget that no bookmark filter touches keeps reading the metric view itself.

What is read from a bookmark:

- report and page filter state, and each slicer's selection: they filter every widget of the copy;
- filters on one visual: they filter that widget only;
- hidden visuals: left out of the copy.

Filter conditions that are translated: a selection of values (`IN`), comparisons, ranges (`BETWEEN`), exclusions, and `AND` / `OR` of those, on columns. Not translated, each reported with its reason: Top N, relative dates, text search, filters on measures or hierarchy levels.

A filter column is matched to a metric view dimension by name, using the dimensions the mapper output names (the dimensions of the mapped visuals and the resolved slicer columns). If a widget's metric view has no known dimension for a filter column, **the widget is left out of the copy** rather than shown unfiltered under the bookmark's name.

| Status | Meaning |
|---|---|
| `page_copy` | Every filter applied to every widget of the page |
| `partial` | The copy exists; a filter, a widget or a display feature was lost (the note lists them) |
| `unsupported` | Nothing a dashboard can hold: a visibility toggle (the bookmark only shows or hides visuals), a display-only bookmark ("Data" off), a bookmark on selected visuals, a state equal to the page. Spotlight and cross-highlight are never carried |
| `unmapped` | A filter state that could not be rebuilt |
| `skipped` | Over the cap of 20 bookmark pages |

Limits to know:

- The copy is static. Its filters are fixed in the dataset queries, and slicer filter widgets are not repeated on it.
- A filter value containing `;`, `$$` or a word like `UPDATE` is refused by the read-only SQL check; that widget is left out and reported.
- Slicers are assumed to filter the whole page (Power BI "edit interactions" are not read).

---

## Drill-through

A page whose `pageBinding` is of type `Drillthrough` is a detail page. It is built like any page (if its visuals are mapped), and gets a filter widget on the drill-through field at the top.

**No link is created.** The dashboard JSON this tool emits has no link from a widget to another page and no way to pass a value to a page, so the reader opens the detail page and picks the value in the filter. The coverage entry says so and names the pages whose visuals use the field.

| Status | Meaning |
|---|---|
| `filter_widget` | Detail page built, filter on the field added (or already there from a slicer) |
| `unsupported` | The drill-through field is a measure |
| `unmapped` | No mapped visual on the detail page, no known dimension for the field, or `dataset_mode: sql` |

---

## Screenshot comparison

Off by default (`screenshot_comparison: true` turns it on). It costs one Power BI export job and one vision-model call per page, and it needs the right to export.

1. **Power BI page images.** Each page is exported as PNG through the Power BI REST API ([Export To File](https://learn.microsoft.com/rest/api/power-bi/reports/export-to-file-in-group)): one job per page, polled until it finishes. This needs the report on a capacity and the tenant setting that allows the identity to export reports as images. At most 20 pages per run.
2. **Dashboard page images.** The tool cannot render a dashboard page to an image from the backend. You supply the images in `lakeview_page_images_json` (`{page display name: base64 PNG}`), for example from screenshots of an earlier run's dashboard. A page without a supplied image is reported as `not_compared`, with whether the Power BI image could be exported.
3. **Comparison.** For each page with both images, a vision model lists the differences through the configured LLM path: `missing_visual`, `wrong_chart_type`, `wrong_values` (where numbers can be read), `layout`, `other`.

The result is in the output (`screenshot_comparison`) and in the per-page coverage. **It never changes the dashboard.** A refused export, a missing capacity, a missing credential, a model error or an unreadable model reply is an entry with a reason, not a failed run. Page images are not returned in the output.

The differences come from a model reading two images. Treat them as hints to check, not as findings.

---

## Output

| Key | Content |
|---|---|
| `dashboard_id`, `dashboard_url`, `status`, `published`, `page_count`, `widget_count`, `dataset_count` | The dashboard |
| `visual_coverage`, `visual_outcomes` | Per-visual status: `mapped`, `approximated`, `table_fallback`, `filter`, `decorative`, `unsupported`, `unmapped`, with a note for every loss |
| `feature_coverage`, `feature_outcomes` | One entry per bookmark and per drill-through field: `feature`, `name`, `page`, `status`, `target`, `note` |
| `page_coverage` | One row per page: visuals by status, share rebuilt, its bookmarks and drill-through fields, its screenshot result |
| `screenshot_comparison` | Only when the comparison is on: a summary and one entry per page |
| `report_definition` | Whether a report definition was available, from where, or why not |
| `coverage_report` | The same coverage as markdown |

### Where to find the coverage

The coverage report is this tool's own deliverable. It is not part of the migration report of the metric view generator (tool 86), for two reasons:

- The generator writes its migration report before a dashboard exists.
- The Dashboard Creator is never handed that report. It receives the mapper's output only (`visual_mappings`, `dashboard_title`, `catalog`, `schema_name`, `slicers`, `skipped_visuals`, `summary`); the mapper reads the generator's output and does not pass it on.

In the app, the result dialog of a run offers the report as a file: **Dashboard coverage report** downloads `<dashboard title>_dashboard_coverage.md`, next to **Dashboard YAML**. The button is there when the Dashboard Creator's output is the result of the run: a run of the Dashboard Creator crew, or a flow that ends with it. A flow that ends with another crew shows that crew's result; read `coverage_report` in the Dashboard Creator task's output in the run's trace instead.

The same section can be added to a migration report in code. `metric_view_utils/report_emitter.py` renders the coverage as a "Dashboard Rebuild Coverage" section (per page, per visual, bookmarks and drill-through, screenshot differences), and `emit_migration_report(..., dashboard=<this tool's output>)` appends it. No tool calls it that way today.

---

## Not verified

Built and tested offline with synthetic reports and fakes. Not run against a Power BI tenant, a Fabric workspace, a Databricks workspace or a model endpoint: the Export To File calls, the image input of the model endpoint and the filtered `MEASURE()` dataset queries on a live warehouse are untested there.
