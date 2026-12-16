# Tool 95 - Databricks Dashboard Creator

**What it is:** Rebuilds a Power BI report as a Databricks AI/BI (Lakeview) dashboard on the deployed metric views, and reports for every visual, bookmark and drill-through page what was rebuilt and what was lost.

It is the last step of the dashboard pipeline: Report References (tool 78) → PBI Visual-UCMV Mapper (tool 94) → Dashboard Creator (tool 95).

---

## What it builds

| Power BI | Dashboard | Where |
|---|---|---|
| Page | Page; a page with nothing rebuilt on it is kept as a text page that says so | `dashboard_creator_utils/build.py`, `sync_filters.py` |
| Visual | bar, line, area, pie, scatter, counter or table widget on the metric view (`MEASURE()`) | `visual_types.py`, `widgets.py` |
| Slicer (also the Chiclet Slicer custom visual) | Filter widget on the page | `filters.py` |
| Slicer synced on two or more pages (sync group) | One filter on the dashboard's global filters page | `sync_filters.py` |
| Measure translated as a selection parameter (`ISINSCOPE` and the like) | The widget passes `<param> => 1` when it groups by the tested column | `visual_matching.py`, `build.py` |
| Bookmark with a filter state | A page named after the bookmark: a copy of its page with filter widgets pre-set to the bookmark's selection, or with the filters fixed in the queries | `bookmarks.py`, `bookmark_pages.py`, `features.py` |
| Drill-through page | The page as a drill-through target, with a filter widget on the drill-through field | `features.py` |

Bookmarks and drill-through need the **report definition** (see below). Without it the tool builds pages, widgets and slicer filters only, as before.

---

## Options

Set on the tool (its settings, or `kasal.yml`). The first group can also be passed as arguments.

| Option | Default | Meaning |
|---|---|---|
| `visual_mappings_json` | from the flow | Output of tool 94 |
| `dashboard_title`, `catalog`, `schema_name`, `warehouse_id`, `parent_path`, `databricks_host` | | Where the dashboard goes. A `parent_path` folder that does not exist is created (workspace `mkdirs`) when the create answers that the path does not exist, and the create is sent again; a folder the caller may not create is named in the error |
| `publish_dashboard` | `true` | Publish after creating |
| `dataset_mode` | `metric_view` | `metric_view`: datasets are the metric views, filters work. `sql`: one grouped SQL dataset per visual, no filters |
| `report_definition_json` | none | The report definition (PBIR parts), see below |
| `bookmark_pages` | `true` | Rebuild bookmarks as pages |
| `bookmark_mode` | `static_copy` | `static_copy`: a filtered copy of the page, always. `filter_defaults`: filter widgets pre-set to the bookmark's selection where a filter widget can hold it, else the static copy. The pre-set form was accepted by the dashboard API but has not been seen rendered, so it is not the default: a default that did not apply would show unfiltered data under the bookmark's name |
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

## What an AI/BI dashboard supports

From the public Databricks documentation (page titles, read on 2026-12-07):

| Feature | Documented | Where |
|---|---|---|
| Saved view of a page (a bookmark) | No such object | |
| Default value of a filter | Yes, set on the filter widget; it applies when the dashboard is loaded without another selection | "Use dashboard filters", section "Set default filter values" |
| Filter values in the URL | Yes, on a published dashboard: `f_<page name>~<widget name>=<value>`; the names are the `name` values in the dashboard file | "Use dashboard filters", section "Filters in published dashboard URLs"; "Export, import, or replace a dashboard", section "Edit a dashboard file" |
| Drill-through to another page | Yes, with no link to configure: the reader right-clicks a data point, picks **Drill to** and a page; on that page the visuals and the filters on the same dataset take the selection | "Use dashboard filters", section "Use drill-through to filter data" |
| Link from a widget to a page, stored in the dashboard | Not documented | |
| Rendered image or PDF of a page from the API | No. A PDF can be downloaded in the UI, and a schedule sends a snapshot to its subscribers; no endpoint returns one | "Share a dashboard", section "Download a published dashboard as a PDF"; REST API reference "Lakeview" (Dashboard, Published Dashboard, Schedule, Subscription) |

The documentation describes these features but does not print the dashboard file fields. The one field this tool writes beyond pages, datasets and widgets is the default value of a filter (`spec.selection.defaultSelection.values`). Its shape was read from dashboard files exported from the editor that Databricks publishes in its public GitHub organisations (for example `databricks/bundle-examples`, `databrickslabs/dqx`); it is not taken from the documentation. Note that the dashboard API stores a widget `spec` as it is sent, unknown fields included, so "the API accepted it" proves little about a field.

---

## Views built with calendar rows

A metric view generated with `calendar_rows: calendar` (tool 86, "Calendar rows") has a row for every calendar period without facts, so to-date and prior-year measures carry on in those months as in Power BI. Grouped by a dimension that is not the calendar's (nation, segment, customer), those rows form one extra group with an empty member, shown as "null" in a table or a bar chart; Power BI has no such member. The view has the dimension `kasal_fact_row`, and `kasal_fact_row = 1` removes exactly those rows (no other group or value changes).

- Tool 94 reads it from each view's YAML (`dashboard_creator_utils/calendar_rows_filter.py`): the dimensions that read only the calendar join, and the fact-row dimension. A mapping grouped by any other dimension gets `fact_row_dimension: kasal_fact_row`. Grouped by the calendar alone, or by nothing, it gets none: there the calendar's rows are the months Power BI shows. `kasal_fact_row` is not offered to the mapping model.
- Tool 95 adds `` `kasal_fact_row` = 1 `` to the widget's query. With `dataset_mode: sql` it goes into the visual's SQL dataset. With `metric_view` the widget gets its own SQL dataset with the condition (`SELECT ... FROM <view> WHERE ... GROUP BY ALL`), as a static bookmark copy does, **only when no filter widget on the page reaches that view**: a widget on its own dataset no longer follows the page's filters, and a filter that silently stopped applying is worse than the empty row. In that case the widget keeps the metric-view dataset and its outcome note says the empty member shows. A dashboard widget-level filter would keep both, but its field in the dashboard file is not documented, so it is not written.
- The outcome note of a filtered widget says "calendar rows left out". The live query of 2026-12-10 on `example_sales`: by nation 25 groups with the condition, 26 without (the extra one empty, `Discount %` 1), every other cell the same.

---

## Bookmarks

A dashboard has no saved-view object. So a bookmark that carries a filter state becomes **a page named after the bookmark**, built in one of two ways.

### Pre-set filters (`filter_page`)

When every filter of the bookmark is a choice of text values of one column (a slicer selection, a basic filter) and applies to the whole page, the page is an interactive copy:

- its widgets read the metric views, as on the original page;
- each filter of the bookmark is a multi-select filter widget whose **default value** is the bookmark's selection;
- the page's other slicers are repeated as filter widgets.

The reader can change the filters; loading the page again brings the bookmark's selection back.

### Static copy (`page_copy`)

Everything a filter widget cannot hold falls back to a static copy: comparisons, ranges, exclusions, `AND` / `OR`, numbers and dates, two filters on one column, a filter on one visual, and `dataset_mode: sql`. `bookmark_mode: static_copy` asks for it always.

On the static copy every widget reads its own SQL dataset, grouped as the visual is, with the bookmark's filters in the `WHERE` clause:

```sql
SELECT `region`, MEASURE(`revenue`) AS `revenue`
FROM `main`.`sales`.`ucm_orders`
WHERE `year` >= 2024 AND `region` IN ('West')
GROUP BY ALL
```

The metric view still evaluates the measures, under the filter. Slicer filter widgets are not repeated on a static copy.

### What is read from a bookmark

- report and page filter state, and each slicer's selection: they filter every widget of the page;
- filters on one visual: they filter that widget only (static copy);
- hidden visuals: left out of the page.

Filter conditions that are translated: a selection of values (`IN`), comparisons, ranges (`BETWEEN`), exclusions, and `AND` / `OR` of those, on columns. Not translated, each reported with its reason: Top N, relative dates, text search, filters on measures or hierarchy levels.

A filter column is matched to a metric view dimension by name. The dimensions come from the mapper output: the dimensions of the mapped visuals, the resolved slicer columns, and `view_dimensions`, the full dimension list of every mapped metric view. With `view_dimensions` a filter on a column no visual shows is applied too. If a widget's metric view has no dimension for a filter column, **the widget is left out of the page** rather than shown unfiltered under the bookmark's name.

| Status | Meaning |
|---|---|
| `filter_page` | Interactive page; every filter is the default value of a filter widget |
| `page_copy` | Static copy; every filter applied to every widget of the page |
| `partial` | The page exists (of either kind); a filter, a widget or a display feature was lost (the note lists them) |
| `unsupported` | Nothing a dashboard can hold: a visibility toggle (the bookmark only shows or hides visuals), a display-only bookmark ("Data" off), a bookmark on selected visuals, a state equal to the page. Spotlight and cross-highlight are never carried |
| `unmapped` | A filter state that could not be rebuilt |
| `skipped` | Over the cap of 20 bookmark pages |

Limits to know:

- A default value is a starting state, not a fixed one.
- On a static copy a filter value containing `;`, `$$` or a word like `UPDATE` is refused by the read-only SQL check; that widget is left out and reported.
- Slicers are assumed to filter the whole page (Power BI "edit interactions" are not read).

---

## Drill-through

A page whose `pageBinding` is of type `Drillthrough` is a detail page. It is built like any page (if its visuals are mapped), and gets a filter widget on the drill-through field at the top.

That is what drill-through needs in an AI/BI dashboard: there is no link to create. A reader right-clicks a data point on another page, picks **Drill to** and the detail page; the visuals and filters there that read the same dataset take the selection. The detail page's widgets and its filter read the metric view dataset the source visuals read, so the filter is filled with the value the reader drilled on.

The coverage entry counts, per page, the visuals a reader can drill from with the field: charts and tables (not counters) that read a metric view of the detail page and show the field. It also gives the filter's identifier in a published dashboard URL (`url_parameter`, to be followed by `=<value>`).

| Status | Meaning |
|---|---|
| `drill_through` | Detail page built with the filter; visuals on other pages can drill to it with the field |
| `filter_widget` | Detail page built with the filter; no visual on another page can pass the field, so the reader opens the page and picks the value |
| `unsupported` | The drill-through field is a measure |
| `unmapped` | No mapped visual on the detail page, no dimension for the field, or `dataset_mode: sql` |

Limits to know:

- For a date field the documentation asks for a date transformation (such as DAILY) on the source chart. The charts here show the plain field; the entry says so.
- No link object is written, so nothing in the dashboard marks the detail page as "the" drill-through page: **Drill to** offers the dashboard's pages.

---

## Screenshot comparison

Off by default (`screenshot_comparison: true` turns it on). It costs one Power BI export job and one vision-model call per page, and it needs the right to export.

1. **Power BI page images.** Each page is exported as PNG through the Power BI REST API ([Export To File](https://learn.microsoft.com/rest/api/power-bi/reports/export-to-file-in-group)): one job for all pages, whose file is a zip with one PNG per page named by page id; a page the file does not hold gets a job of its own, three at a time. A job is waited for up to eleven minutes, half a minute more per further page (status calls start three seconds apart and settle at the interval the service asks for, 30 seconds). This needs the report on a capacity and the tenant setting that allows the identity to export reports as images. At most 20 pages per run. A report that does not render in Power BI is still exported, as a blank page: such an image (one colour) is reported as `not_compared` and is not sent to the model.
2. **Dashboard page images.** No documented API returns a rendered dashboard page (see "What an AI/BI dashboard supports"), so the tool cannot produce the image. You supply the images in `lakeview_page_images_json` (`{page display name: base64 PNG}`), for example from screenshots of an earlier run's dashboard. A page without a supplied image is reported as `not_compared`, with whether the Power BI image could be exported. So the comparison takes two runs of the tool: the first builds the dashboard, you take the screenshots, and the second (which updates the same dashboard) compares.
3. **Comparison.** For each page with both images, a vision model lists the differences through the configured LLM path: `missing_visual` (a slicer counts as a visual), `wrong_chart_type`, `different_series` (the same kind of chart, split into other series), `wrong_values` (where numbers can be read), `number_format` (the same number shown another way), `layout`, `other`.

The result is in the output (`screenshot_comparison`) and in the per-page coverage. **It never changes the dashboard.** A refused export, a missing capacity, a missing credential, a model error or an unreadable model reply is an entry with a reason, not a failed run. Page images are not returned in the output.

The differences come from a model reading two images. Treat them as hints to check, not as findings.

---

## Output

| Key | Content |
|---|---|
| `dashboard_id`, `dashboard_url`, `display_name`, `parent_path`, `path`, `status`, `published`, `page_count`, `widget_count`, `dataset_count` | The dashboard; `path` is its workspace file, `<parent_path>/<display_name>.lvdash.json` |
| `visual_coverage`, `visual_outcomes` | Per-visual status: `mapped`, `approximated`, `table_fallback`, `filter`, `decorative`, `unsupported`, `unmapped`, with a note for every loss |
| `feature_coverage`, `feature_outcomes` | One entry per bookmark and per drill-through field: `feature`, `name`, `page`, `status`, `target`, `note` (a drill-through entry also has `url_parameter`) |
| `page_coverage` | One row per page: visuals by status, share rebuilt, its bookmarks and drill-through fields, its screenshot result |
| `screenshot_comparison` | Only when the comparison is on: a summary and one entry per page |
| `report_definition` | Whether a report definition was available, from where, or why not |
| `coverage_report` | The same coverage as markdown |

### Where to find the coverage

The coverage report is this tool's own deliverable. It is not part of the migration report of the metric view generator (tool 86), for two reasons:

- The generator writes its migration report before a dashboard exists.
- The Dashboard Creator is never handed that report. It receives the mapper's output only (`visual_mappings`, `dashboard_title`, `catalog`, `schema_name`, `slicers`, `skipped_visuals`, `view_dimensions`, `summary`); the mapper reads the generator's output and does not pass it on.

In the app, the result dialog of a run offers the report as a file: **Dashboard coverage report** downloads `<dashboard title>_dashboard_coverage.md`, next to **Dashboard YAML**. The button is there when the Dashboard Creator's output is the result of the run: a run of the Dashboard Creator crew, or a flow that ends with it. A flow that ends with another crew shows that crew's result; read `coverage_report` in the Dashboard Creator task's output in the run's trace instead.

Headless (`kasal run … deploy` with `dashboard: true`), the coverage is written to `out/dashboard_publish/coverage.md`. When the deploy created only part of the metric views, the dashboard is still built from those, and the SDK appends a section **Metric views not deployed** to that file: each view the deploy did not create, with the deployer's reason. The tool itself is unchanged and is not told about them; a visual that reads only a missing view comes out of the mapper unmapped, as in the app. See [build the dashboard in the same command](./03-migration-without-the-ui.md#build-the-dashboard-in-the-same-command).

The same section can be added to a migration report in code. `metric_view_utils/report_emitter.py` renders the coverage as a "Dashboard Rebuild Coverage" section (per page, per visual, bookmarks and drill-through, screenshot differences), and `emit_migration_report(..., dashboard=<this tool's output>)` appends it. No tool calls it that way today.

---

## Visual types

`dashboard_creator_utils/visual_types.py` has one rule per Power BI visual type, and so one coverage status:

| Power BI | Widget | Status |
|---|---|---|
| bar / column, clustered, stacked | bar (horizontal for "bar") | mapped |
| 100 % stacked bar / column / area | bar / area, stacked | approximated: stacked values, not shares |
| line, area, stacked area | line, area | mapped |
| line and clustered / stacked column (combo) | bar | approximated: the line series is a column. The editor has a combo chart, but its dashboard file fields are not documented, so it is not written |
| ribbon, waterfall, funnel, treemap | bar | approximated, what is lost named |
| pie, donut | pie | mapped / approximated (donut) |
| scatter | scatter (bars or a counter with one measure) | mapped / approximated |
| card, new card | counter | mapped |
| KPI, gauge | counter | approximated: no trend, target, min or max |
| multi-row card, matrix | table | approximated: no hierarchy |
| table | table | mapped |
| slicer, list / text / button slicer, Chiclet Slicer | filter widget | filter |
| map, filled map, shape map, Azure map, ArcGIS, decomposition tree | table | table_fallback |
| text box, image, shape, button, page / bookmark navigator, visual group | none | decorative (counted, not in the share) |
| Q&A, key influencers, smart narrative, R / Python visuals, paginated report visual, HTML Content | none | unsupported |

**Custom (marketplace) visuals.** A custom visual's type is its name followed by the id it was published under. The Chiclet Slicer and HTML Content are known by name. Any other type is matched by a word in its name to the nearest standard widget, `approximated` with the type named in the note: "…slicer", "…filter", "…timeline" become a filter; "…gauge", "…card", "…kpi" a counter; "…table", "…matrix", "…grid" a table; "…bar", "…column", "…bullet", "…histogram" bars ("…tornado" horizontal); "…line", "…area", "…pie" / "…donut", "…scatter" / "…bubble" their chart; "…map" a table. A type that matches nothing is shown as a table (`table_fallback`). Lakeview has no public spec for a custom widget, so the nearest standard widget is the closest rebuild.

---

## Matching visuals to views (tool 94)

The mapper used to send the visuals to a model, at most 50 per run with at most 15 views of 15 measures each, and when the model's reply could not be read it put **every visual on the first view** with that view's first two measures. On a large report that is what happened: all 200 rebuilt widgets read the same calendar view, and the coverage report counted them as rebuilt (37 %).

Now (`dashboard_creator_utils/visual_matching.py`):

1. **By name first.** The generator names each measure after the Power BI measure and writes the Power BI name in its comment (`PBI: <name> · …`); dimensions are named after their columns. A visual's shown measures (its roles, from tool 78: `roles`, e.g. `{"Category": ["Store.region"], "Y": ["Sales.Net Sales"]}`) are looked up in every view; the view holding most of them wins, then the one holding most of its columns. An implicit aggregate (`Sum(T.c)`) reads the view's measure of that column.
2. **What is not carried is a note, and a note makes the visual `approximated`:** a measure in another view or in none, a column that is not a dimension, a column the widget has no room for (a counter shows none, a pie one, a bar or line two), a **visual-level filter** (a field the visual binds that no role shows).
3. **A visual whose measures are in no view is `unmapped`**, and its reason names them ("measure(s) in no deployed metric view: …").
4. **The model, only on request** (`model_matching: true` on tool 94, default off), is asked about the unmatched visuals, in batches of 20, with every view and every name. Its answers are checked: the view must be deployed, the measures and dimensions must be the view's, and a measure that translates another named Power BI measure is refused. A kept answer is `approximated` ("matched by the model, not by name"). It is off by default because on a large real report the model offered a different measure (a budget figure for an actual, raw counts for a ratio) far more often than the same one under another name.

Every visual gets an entry; tool 95 reports the mapper's reason for each unmapped one. The mapper output also lists the report's pages in order (`pages`).

## Synced slicers

A Power BI slicer can be kept in step on several pages (the "Sync slicers" pane); each copy carries the group's name (`syncGroup.groupName`, read by tool 78 as `sync_group`, also from a legacy report). A group whose slicers sit on two or more pages, on one dimension, becomes **one filter on the dashboard's global filters page** (`"pageType": "PAGE_TYPE_GLOBAL_FILTERS"`), bound to every metric-view dataset with the dimension. Each slicer of the group is `filter`, and its note states the difference: the global filter also reaches pages that read a view with the dimension but had no copy of the slicer; a copy on a page where no rebuilt widget reads the dimension is said to filter nothing there. Metric-view mode only; in SQL mode the slicers stay with the page filters, which report them.

A slicer on a column no view has (a disconnected selector table or a field parameter) is `unmapped` with the table named.

## Selection parameters

A measure translated from `ISFILTERED` / `HASONEVALUE` / `ISINSCOPE` reads an `int` parameter of its view, default 0, with a stated difference (`metric_view_utils/selection_grouping.py`). Power BI's test is true on every row of a widget grouped by the tested column. So a mapping whose widget groups by that column gets `view_parameters: {<param>: 1}`, and tool 95 gives the widget its own SQL dataset `SELECT … FROM <view>(<param> => 1) GROUP BY ALL` (the metric-view parameter syntax; a dataset that is the view itself, `asset_name`, cannot pass one). The widget then shows Power BI's value. The tested column is read from the comment the generator writes over the parameter (`# T[c]: pass 1 where …`). A widget not grouped by it reads the default, Power BI's value with nothing selected on the column; both are said in the note, neither lowers the status. A widget on its own SQL dataset is not reached by the page's filter widgets, which its note says. Not yet run against a warehouse: the report this was built for had no parameterised view deployed.

## Coverage before and after (2026-12-10)

Offline: tools 78, 94 and 95 run in-process, the Lakeview API faked, nothing published. "Before" is the code at `e334a831e`.

| Report | Before | After |
|---|---|---|
| `example_sales` (benchmark) | 7 of 7 (1 filter, 6 mapped), with the model; without it 4 mapped, 2 approximated, 1 unmapped, all on the first view | 7 of 7 (1 filter, 6 mapped), by name, no model call |
| Made-up retail report (`retail_report_fixture.py`) | 11 visuals, 100 % | the same |
| The same, extended (`test_dashboard_pipeline_retail_report.py`: synced slicer, visual group, text page, selector card, filtered card, custom gauge) | 14 of 17 visuals reported, 100 %: the three the model did not answer were left out of the report | 17 visuals, 92.9 %: 7 mapped, 2 approximated, 4 filter, 1 unmapped (its measure is in no view), 3 decorative |
| A large customer report (11 pages, 858 visuals; its `.pbit`, against its 21 deployed views) | 931 entries, 40.7 % claimed: every widget on one view (the fallback above). With the model: 674 entries (only 50 visuals sent), 19.8 % | 866 entries, 21.7 % by name: 15 mapped, 13 approximated, 36 filter (34 of them synced slicers as 5 global filters), 223 unmapped with a reason, 8 unsupported, 571 decorative (175 visual groups, before `unknown` and unmapped). With `model_matching`: 25.1 % |

On the large report 161 of the 223 unmapped visuals show only measures that are in no deployed view (selector, wrapper and variance measures the generator did not translate); the rest are slicers on disconnected selector tables. Raising that share is the generator's work, not the dashboard's. The published run of that report counted 936 entries (the Fabric definition of the published report, not the `.pbit`); slicer entries are now one per shown column, not per bound column.

---

## Verified, and not

Run on 2026-12-07 against a Databricks demo workspace (two metric views on tables built from the public `samples.tpch` data, a serverless SQL warehouse) and a Power BI test report on a capacity, through the headless SDK in-process:

| What | Result |
|---|---|
| Create the dashboard of the synthetic report in `tests/unit/services/tools/dashboard_creator_utils/retail_report_fixture.py` | Accepted: 5 pages, 6 datasets, 22 widgets, read back unchanged in number and name, the bookmark pages and the drill-through page included |
| Dataset queries of a static bookmark copy (`MEASURE() … WHERE … GROUP BY ALL`) | All four executed on the warehouse |
| Every widget query on the metric view datasets, as SQL | All executed, also under the pre-set filter values |
| Default filter values | Stored and read back unchanged |
| Run the tool a second time | Updated the same dashboard. Before, the second run failed with `ALREADY_EXISTS`: the tool looked for the dashboard in the first page of the dashboard list. It now asks for the dashboard's workspace file in the target folder |
| Publish | Done through the REST API (the 2026-12-07 run published separately, without embedded credentials; see the browser check below) |
| Power BI Export To File, one page | A PNG came back (about 1.5 MB) |
| Vision model call with two images | The model endpoint accepted the image blocks and returned a JSON list of differences, which was parsed into the report |

### Browser check, 2026-12-08

The same fixture was published twice to a Databricks demo workspace, once with `bookmark_mode: static_copy` and once with `filter_defaults`, drill-through on in both. The metric views were built from synthetic `sales_flat` / `returns_flat` tables (2022–2025, 3 categories, 12 products, 8 countries in 4 regions, 3 channels). The visuals came from the real mapper with only its LLM call stubbed. The dashboards were opened in the browser, signed in by the user, and every page was looked at.

| Page | Static copy | Filter defaults |
|---|---|---|
| Overview | Region and Channel filters, Sales Card 4.15M (SQL: 4.145M), Region Bar, Year Line (2 series), Returns Col: all render, values match SQL | Same |
| Products | Year filter, Cat Pie (donut, Category legend), Cat Table (4 columns): render | Same |
| Category detail (drill target) | Category filter, Detail table (5 columns): renders | Same |
| Home market (bookmark) | Filtered copy, Germany / North: Sales Card 371.03K (SQL: 371,028), Region Bar shows North only | Filter widgets Country = Germany and Region = North preset on load; same values |
| Recent years (bookmark) | Filtered copy of the year comparison (`>= 2025`): Sales Card 1.27M (SQL: 2025 only), Year Line one point | Same |
| Hide trend | No page (reported `unsupported`) | No page |

Interactions verified on screen:

- **Filter on Overview**: Region = North changes the Sales Card from 4.15M to 833.43K (SQL: 833,432) and the Region Bar to North only; the URL gains `f_page_Overview~f_Overview_region.s=North`.
- **URL parameter on the drill-through page**: `f_page_Category_detail~f_Category_detail_category=Dairy` (the form `url_parameter` gives, without `.s`) is normalised by Lakeview to `.s=Dairy`; the page shows only the four Dairy rows. `…=Snacks` (with `.s`) gives the same result.
- **Chart types** match the fixture: card → counter, clusteredBarChart → bar, lineChart → line, columnChart → bar, pieChart → pie, tableEx → table, slicers → filter widgets (the Chiclet slicer too).
- **Values**: every checked total matches the warehouse (returned units 4004 / 3996 / 4000 per category; the equal-looking bars are the data).
- **Console**: no errors from the dashboard; four `net::ERR_FAILED` resource loads per page load, not identified.

Not verified, and open:

- **Drill to.** The browser tool sends no right mouse button, and a synthetic `contextmenu` event (with and without hover, and with Shift+F10) opened only the widget menu, never a "Drill to" entry. So it is not seen that a right-click on the Products pie offers the Category detail page, nor that it fills the Category filter. The documented mechanism is the shared dataset (the source chart needs the field, the target visuals read the same metric view); the filter widget is part of the design and is not the only path.
- **Titles.** Widget titles are the mapper's `chart_title`, which comes from the visual id (`Region Bar`, `Cat Pie`, `Returns Col`). The creator never reads a Power BI visual's own title from the report definition, so a report with real titles gets the id-based ones too. The fix belongs in the report-definition reader and the mapper, not in the creator's widget code.
- **Number format.** Table and pie values show Power BI-free defaults (`247770.00`, no thousands separator). The creator does not carry the measure format from the report.
- **Publish.** The tool publishes with `embed_credentials: true`. The earlier statement in this section, "without embedded credentials", was wrong for the code as it is.
- **A screenshot comparison of a rebuilt page.** The dashboard-side image in the earlier test was a stand-in drawing, not a rendered dashboard page, so the differences the model returned say nothing about a rebuild. The browser check above did not run the comparison.
- Date and number defaults of filter widgets, which is why they are not written.

### Screenshot comparison, run on 2026-12-09

Run against the real services for the benchmark model `example_sales` (the published semantic model and its report with the pages Overview, By nation and Customer detail), with `screenshot_comparison: true`. **Outcome: after the report was corrected and published again, the comparison ran inside the tool with its setting on and compared the Overview page** (the last part of this section). The first runs compared no page: the report as first published did not render in Power BI, so there was no Power BI page image.

What ran, each through the tool's own `_run` inside the backend started in-process (the SDK's `local_app`, signed in with a CLI profile), with a service principal for Power BI:

| Step | Result |
|---|---|
| Source rows and metric views | The sample rows and the two metric views of the reconciliation run of the same day, recreated in a scratch schema (the views by SQL from the recorded YAML, not by the generator) |
| Report references (tool 78) | Read the report definition from Fabric: 3 pages, 7 visuals, 4 measures |
| Visual mapper (tool 94), real model call | 2 of 6 visuals mapped (the Net Revenue card and the month line). The table by nation, the bar by market segment, the customer table and the Revenue vs Target % card are unmapped: these metric views have the dimensions `date_month` and `date_year` only and no such measure. The year slicer resolved to no dimension |
| Dashboard Creator (tool 95) | Created the dashboard in a user folder through its own REST path, updated it on the second and third run, published it: 1 page (Overview), 2 widgets, 1 dataset |
| Bookmark and drill-through | The report has one bookmark (Nation view) and one drill-through page (Customer detail, on `Dim_Customer[nation]`). The dashboard got neither: the bookmark is `unsupported` ("same filter state as its page: nothing to keep"), the drill-through is `unmapped` ("the detail page has no visual mapped to a metric view") |
| Export To File with the service principal, on a trial capacity | Accepted (HTTP 202) and finished as `Succeeded`, after about 560 seconds per job. Three jobs at once were accepted. Every image was blank: 2560 x 1460 pixels, one colour. PDF and PPTX exports of the same report were empty as well |
| The report in the browser (the user's own session, signed in by itself) | The report page stays in its loading state: no visual, no data query. The model itself answers a DAX query. The report definition is the cause, not the export (see the follow-up below for which part) |
| Dashboard page image | A screenshot of the published dashboard's Overview page, taken in the browser. The tool cannot produce it; the embedded address of a dashboard answered "This dashboard is unavailable" when opened directly |
| Vision model, through the configured LLM path | Called once outside the tool on the blank export and the dashboard screenshot, to see the path work: the default model accepted both images and its JSON reply was parsed. It listed the dashboard's two widgets as `missing_visual` of the Power BI page, which is the wrong way round and the reason a blank image is now refused |

Per page, as the tool reported it on the last run (the comparison attached to the page coverage):

| Page | Visuals | Screenshot |
|---|---|---|
| Overview | 4: 2 mapped, 2 unmapped (50%) | `not_compared`: the Power BI export is a blank image |
| By nation | 2 unmapped, bookmark `unsupported` | `not_compared`: the page has no rebuilt dashboard page |
| Customer detail | 1 unmapped, drill-through `unmapped` | `not_compared`: the page has no rebuilt dashboard page |

Looking at the dashboard page by eye: the counter shows 426,848,786.9, which is the metric view's value and the value the Power BI model returns for `[Net Revenue]`; the line chart shows Net Revenue by month from 1992 to 1998 with one series per year (the mapper added `date_year`), where the report has one line.

Defects found and fixed in this run:

- **A job was waited for 180 seconds only.** The first run reported "not finished after 180s". A job is now waited for up to eleven minutes, and jobs run three at a time.
- **A blank export was a page image.** It would have been compared, and the model's answer taken as differences. A one-colour image, on either side, is now `not_compared` with that reason.
- **Tool 78 listed `pages.json` as a page and lost the page order.** The dashboard's pages came out in another order than the report's. The file is now read for the order and is no page.
- **Tool 78 reported every measure of a PBIR visual as a column** (`measures: []`), so the automatic title read "Net Revenue, market_segment" and the mapper was given no measure names. A measure is now a measure; the title reads "Net Revenue by market_segment". With the measure names the mapper no longer mapped the Revenue vs Target % card to `net_revenue`, which the first run did (the card then showed the net revenue under that title).

**Follow-up, same day: why the report does not render, and one comparison of two rendered pages.**

The cause was found without changing anything in Power BI, by correcting the report definition in the browser's own copy of the service's answer and reloading the page:

- **`definition/version.json` said `1.0.0` while the pages and visuals use the 2.0.0 schemas.** With `2.0.0` the same parts render: all three pages, with data (Net Revenue 426.85M, the table total 426,848,786.90 over 2,960 orders). Removing the base theme, the bookmark or every visual changed nothing.
- **A table column carried `"active": true`.** That flag belongs to a drill level of a chart axis. On the column of a table it left the table's measures undisplayed: only `nation` (and only `customer_name`) showed. Without it the tables show all their columns.

Both are corrected in the report folder of the benchmark model, with tests. At that point the corrected report was not yet published, so the report in Power BI was still the one that did not render.

With a rendered Power BI page available that way, the Overview page was compared once:

- Power BI image: a browser capture of the published report's Overview page, rendered by Power BI with the version corrected in the browser only. It is not an Export To File image.
- Dashboard image: a browser screenshot of the published dashboard's Overview page, as before.
- Through the feature's model step (`compare_page`, the default model, the configured LLM path), called directly. **Not through the tool's `_run`**: the tool takes the Power BI image from Export To File only, and that image is blank. The run through `_run` with the setting on reported the same as before: 3 pages, 0 compared, Overview `not_compared` for a blank export.

What the model listed, and whether it is true when both images are looked at:

| Kind | What it said | True? |
|---|---|---|
| `missing_visual` | The bar chart of Net Revenue by market segment is not in the dashboard | True |
| `wrong_values` | Power BI shows "426.85M", the dashboard "426,848,786.9" | False as a value: it is the same number. True as a difference in how it is displayed |
| `wrong_chart_type` | Power BI shows one line, the dashboard one line per year | True as a difference, under the wrong kind: both are line charts, the dashboard splits the series by year |
| `layout` | Card top left, bar chart below, line chart right in Power BI; line chart left, card right in the dashboard | True |

Not listed by the model: the year slicer of the Power BI page, which the dashboard does not have.

**After that comparison, two changes in code:**

- **The kinds.** The model had called a number in another format a wrong value and a line split by year a wrong chart type, and had passed over the slicer. The instructions now name `number_format` and `different_series`, say that a slicer is a visual, and ask for every Power BI visual in turn. The same two images, compared again through the model step:

    | Kind | What it said | True? |
    |---|---|---|
    | `missing_visual` | The bar chart by market segment is not in the dashboard | True |
    | `different_series` | One line in Power BI, one line per year in the dashboard | True, and now under the right kind |
    | `number_format` | "426.85M" in Power BI, "426,848,786.9" in the dashboard | True, and no longer a wrong value |
    | `other` | The year filter shows three years as checkboxes in Power BI; the dashboard shows seven years in a legend | Half true: the slicer is seen now, but it has no counterpart at all (the legend is not one), and three years are only what fits in the slicer's box |
    | `layout` | Card top left, bar chart below, line chart right, slicer top right; line chart left, card right in the dashboard | True |

- **One export job for all pages.** Asked for two named pages, the service returned one zip with a PNG per page, named by page id, in the time of one job. The tool now starts one job for all pages and reads the zip by page id; a page the zip does not hold gets a job of its own. Checked on the service only for the shape of the file (the pages were blank, the report being the unpublished one); the new code path itself has run in unit tests only.

**The run that closes it: the corrected report, published again, compared inside the tool.**

The corrected report folder was published under the same name (the old report deleted first). Then, with nothing changed in the browser:

| Step | Result |
|---|---|
| The report in the browser | All three pages render with data: Overview (card 426.85M, bar chart, line chart, slicer), By nation (table with four columns, total 426,848,786.90 over 2,960 orders, card 0.95), Customer detail (table with three columns) |
| Export To File through the tool's export code | One job for the three pages, 28 seconds, a zip read by page id: three PNGs of 2560 x 1460, none blank. This was the first use of the one-job export against the service |
| Tool 78, mapper | As before: 3 pages, 7 visuals, 4 measures; 2 of 6 visuals mapped |
| Dashboard Creator, first run, setting on | Dashboard created and published (1 page, 2 widgets). Overview `not_compared`: no dashboard page image supplied yet. 38 seconds |
| Dashboard page image | **A browser screenshot of the published dashboard's Overview page, taken by hand and supplied in `lakeview_page_images_json`.** The tool cannot take it |
| Dashboard Creator, second run, setting on, image supplied | Dashboard updated. **Overview `compared`: 5 differences.** 46 seconds, the export and the model call included |

Per page, from the tool's output and its coverage report:

| Page | Visuals | Screenshot comparison |
|---|---|---|
| Overview | 4: 2 mapped, 2 unmapped (50%) | 5 difference(s) |
| By nation | 2 unmapped, bookmark `unsupported` | not compared: the page has no rebuilt dashboard page |
| Customer detail | 1 unmapped, drill-through `unmapped` | not compared: the page has no rebuilt dashboard page |

By nation and Customer detail have no dashboard page because the metric views of this model have the dimensions `date_month` and `date_year` only: a table by nation or by customer and a bar by market segment cannot be mapped, and the Revenue vs Target % measure is in no view.

The differences the tool reported for Overview (Power BI image from Export To File, model `databricks-claude-sonnet-4-5`), each checked against the two images:

| Kind | Visual | Detail | True? |
|---|---|---|---|
| `missing_visual` | Net Revenue by market_segment bar chart | The bar chart is not present in the dashboard | True |
| `missing_visual` | Year filter with checkboxes (1992, 1993, 1994) | The year slicer is not present in the dashboard | True (the slicer holds more years than the three its box shows) |
| `number_format` | Net Revenue card | Power BI shows '426.85M' while the dashboard shows '426,848,786.9' | True |
| `different_series` | Net Revenue by year_month line chart | One line in Power BI, one line per year in the dashboard | True |
| `layout` | Overall page layout | Card top left, bar chart bottom left, line chart right in Power BI; line chart left, card right in the dashboard | True |

Nothing on the page was missed, and nothing was reported that is not there. The same five lines are in the coverage report's "Screenshot differences" table, and "5 difference(s)" is in the Overview row of its per-page table.

What the differences say about the rebuild, not about the comparison: the mapper gives the line chart `date_year` as a second dimension, which splits the line by year; the counter shows the full number where the Power BI card shows display units; the layout is not carried over.

Still not verified:

- More than one compared page, and a page with tables: the other two pages of this report have no dashboard page.
- Whether the differences are as good on other reports: one page was judged, by one reader.
- The dashboard page image is supplied by hand. Nothing takes it automatically.
- The zip of a report whose page ids are not readable names (Power BI Desktop writes generated ids), and an export on another kind of capacity.
- The run through a crew or the `kasal run dashboard` flow: the three tools were called directly.

### Titles and number formats (code change after the browser check)

The two gaps above are addressed in code. Both were seen on screen on 2026-12-09 (see the end of this section).

**Titles.** The author's title is read from the report definition:

- PBIR `visual.json`: `visual.visualContainerObjects.title[].properties`, with `text` and `show` as literal expressions (`{"expr": {"Literal": {"Value": "'Total sales'"}}}`).
- PBIR-Legacy `report.json`: `config.singleVisual.vcObjects.title[].properties`, read by the same rule.

Precedence: `show` false means no title (`title_shown: false`, the widget gets `frame.showTitle: false`); an explicit text is used; otherwise Power BI's automatic title from the fields, `<Measure> by <Dimension>`; otherwise the id-derived title the mapper always gave. The automatic wording is an approximation of Power BI's: the public schemas do not state it. The title travels as `title` and `title_shown` on the reference (tool 78), is applied over the model's `chart_title` by the mapper, and reaches the widget frame in the creator.

**Number formats.** A measure's metric-view `format` (written by the translator from the Power BI `formatString`) becomes a Lakeview `format` object on the counter value, the chart encoding, or the table column:

| Metric-view format | Lakeview `format` |
|---|---|
| `number`, `decimal_places` max / exact | `{"type": "number-plain", "abbreviation": "none", "decimalPlaces": {"type": …, "places": N}}` |
| `currency` with `currency_code` | `{"type": "number-currency", "currencyCode": "EUR", …}` |
| `percentage` | `{"type": "number-percent", "decimalPlaces": …}` |
| `abbreviation: compact` | kept (`abbreviation: "compact"`) |
| scientific, another abbreviation, a byte or date type, a hidden group separator, a currency without code | not mapped: the Lakeview default is kept, the widget becomes `approximated`, and the reason is in the coverage note |

The earlier draft used a table `numberFormat` pattern string; it was removed. The public Lakeview widget reference gives table columns the same `format` object as counters and axes.

**Verified offline (unit tests and the fixture pipeline):**

- The widget JSON the creator builds from the fixture carries the titles and formats above. Example, counter: `{"encodings": {"value": {"fieldName": "sales_amount", "format": {"type": "number-plain", "abbreviation": "none", "decimalPlaces": {"type": "max", "places": 0}}}}, "frame": {"showTitle": true, "title": "Total sales"}}`. Example, table column: `{"fieldName": "gross_margin", "format": {"type": "number-currency", "currencyCode": "EUR", "abbreviation": "none", "decimalPlaces": {"type": "exact", "places": 2}}}`.
- The PBIR title shape is checked against the public `microsoft/json-schemas` visual configuration (version 2.0.0 defines a `title` object with `show` and `text`) and the Microsoft-published PBIR formatting guide (`microsoft/skills-for-fabric`, `formatting.md`, which gives the `Literal.Value` form and the single-quoted text).
- The Lakeview `format` field names come from the public `databricks/databricks-agent-skills` widget specification (`1-widget-specifications.md`): `encodings.<x>.format` with `number-plain` / `number-currency` / `number-percent`, `abbreviation`, `decimalPlaces`, and `currencyCode`.

**Not verified:**

- The PBIR-Legacy `report.json` title path (`singleVisual.vcObjects`) is taken from the earlier design note, not from a public schema or an exported legacy report in the repo.
- A chart with two measures and no series (the fixture's line chart) puts its measures in `y.fields`, and no `format` is written there: its axis showed the Lakeview default (`50K`).
- `hideGroupSeparator` has no documented Lakeview option, so such measures keep the default separators.
- Power BI's exact automatic title wording.
- Whether the title and format actually match the Power BI visual on a real report: not compared.

**Seen on screen, 2026-12-09.** The fixture dashboard (`filter_defaults`) was created and published through the REST API on a Databricks demo workspace, over metric views on synthetic rows that carry no `format` of their own, so every format on screen comes from the widget. Two counters were added through the same creator path, because the fixture has no currency or percent counter: gross margin (currency) and a margin share (`percentage`, one decimal). Read back through the API, all 28 widget specs were identical to what was sent, `format` objects and frames included. In the browser, signed in as the user, the Overview and Category detail pages were looked at:

| Check | Seen |
|---|---|
| Explicit title (`Total sales`) on the counter | Yes |
| Title switched off (region bar) | Yes: the widget has no title row |
| Automatic title (`Returned Units by category`) | Yes |
| Counter, `number-plain`, max 0 decimals | Yes: `189,667` (SQL: 189667.20) |
| Counter, `number-currency` EUR, 2 decimals | Yes: `€68,481.25` (SQL: 68481.25) |
| Counter, `number-percent`, 1 decimal | Yes: `36.1%` (SQL: 0.36106) |
| Table columns | Yes: `13,839` (max 0), `95` (exact 0), `€5,072.83` (currency) |
| Bar axis with a `format` | Rendered (`10,000` … `50,000`); not compared with an unformatted axis |

Not looked at on screen: the Products page (the pie's `angle` format and its table), the two bookmark pages, tooltips and data labels, `abbreviation: compact`, and a currency other than EUR. The automatic title of a table with three measures reads `Sales Amount and Units Sold and Gross Margin by product_name`: the wording joins every measure with "and" and uses the raw column name.
