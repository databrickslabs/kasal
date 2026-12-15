# Tool 86 - UC Metric View generator

**What it is:** The core migration tool. Takes extracted Power BI data (measures, M-Query sources, relationships) and runs the full pipeline to produce Unity Catalog Metric View YAML definitions and deploy SQL for each fact table.

---

## Why it exists

UC Metric Views are Databricks's governed semantic layer: they define business metrics in a reusable, queryable format. Manually converting hundreds of DAX measures, M-Query source definitions, and relationship structures to UC Metric View YAML is weeks of work. Tool 86 automates this pipeline end-to-end.

## What problem it solves

- **The core migration challenge:** DAX to SQL translation, dependency ordering, join detection, and YAML generation, all in one deterministic pipeline
- **Reproducibility:** Same input always produces the same output (no LLM required by default)
- **Scale:** A 470-measure model completes in under 30 seconds; 823 tests validate correctness

---

## How it works

```text
Input: measures_json + mquery_json + (optional) relationships_json + config_json
    |
    v
MQuery Parser: identify fact tables and source SQL
    |
    v
DAX Translator: 14+ patterns to SQL expressions per measure
    |
    v
Kahn's Algorithm: topological sort of measure dependencies
    |
    v
Join Detector: discover dimension joins from DAX references + relationships
    |
    v
YAML Emitter: generate UC Metric View YAML per fact table
    |
    v
SQL Emitter: generate CREATE METRIC VIEW SQL per fact table
    |
    v
Output: {yaml: {...}, sql: {...}, stats: {...}, migration_report: "..."}
```

### Order of the translation steps

For each fact table, a measure passes these steps until one gives it SQL the guards accept:

1. **Rules.** The pattern translator. With `use_llm_fallback` and the default `translation_mode` (`llm_first`), only its exact patterns run.
2. **A measure of the view under a filter.** `CALCULATE([Sales Amount], Sales[channel] = "Online")` becomes `SUM(source.sales_amount) FILTER (WHERE source.channel = 'Online')` when the referenced measure is one plain aggregate of the fact (`SUM`, `COUNT`, `AVG`, `MIN`, `MAX` of one column, or `COUNT(*)`) and every filter is a literal predicate on a column the fact's Power Query groups by. A filter on a dimension table, on a column the query aggregates, `ALL`, `REMOVEFILTERS` or a time function is not this rule.
3. **Measure arithmetic.** A measure that is arithmetic over measures of the same view becomes `MEASURE()` references.
4. **LLM** (`use_llm_fallback: true`). Every measure that has no accepted SQL at this point is sent: a measure no rule matched, and a measure whose rule SQL a guard rejected. The prompt names the guard's finding for the latter.
5. **Measure arithmetic again**, for a measure that reads one the LLM translated.

**Guards.** SQL from any step is accepted only when it passes the same checks; otherwise the measure stays untranslated with the finding as its reason, and no other measure is resolved against it. The checks reject SQL that still holds DAX (`CALCULATE(`, `SUMX(`, `TOTALYTD(`, `REMOVEFILTERS(`, a `Table[column]`, a variable), a SQL window function (`OVER`), and SQL that dropped a part of the DAX: a ratio's denominator, an exclusion, a year shift, a period function (`TOTALYTD`, `PREVIOUSMONTH`, `DATESINPERIOD`), or the removal of a filter (`CALCULATE` whose only filter arguments are `ALL`, `REMOVEFILTERS`, `ALLEXCEPT` or `ALLSELECTED`). An LLM answer also has to read the columns and measures the DAX reads, and three more checks apply to it (`llm_answer_checks.py`, `what_if_parameter_route.sentinel_violation`):

- **A name the view does not have.** A name read from the fact (`source.<name>` or with no qualifier) must be a column of the fact, a column the DAX names, or a measure or parameter of the view; a name read through a join must be a column of the joined table; a qualifier that is neither `source` nor a join is refused. The fact's columns are the source view's real columns when the run has them, else the select list of the table's query (both sides of `a AS b`); the same list is given to the model, a name with a space in backticks. A table whose columns are not known (`SELECT *`, a query inside the select list) is not checked. The reason names the name, and the real column when only the spelling differs: `the SQL reads sales_stage, which is not a column of the source and not a dimension or measure of the view (the column is `Sales Stage`)`. The name is not rewritten: the rules do not translate a column with a space either.
- **A number for a measure that is not one.** A SQL that is only a number, for a DAX that reads a column, a measure or a parameter, is refused: `the SQL is a constant and the DAX is not`.
- **A what-if parameter computed into a number.** The placeholder that stands for a what-if parameter has to reach the SQL as written (see "What-if parameters").
- **A referenced measure's own filter dropped.** `CALCULATE([Lost Time], Facts[kbi] IN {"A", "B"})` where the rules translated `[Lost Time]` as `SUM(source.value) FILTER (WHERE source.version = '0000')` still filters on that version in DAX (the inner measure's filter applies inside). An answer that calls neither `MEASURE(lost_time)` nor carries each `FILTER (WHERE ...)` term of the rules' SQL of the referenced measure is refused: `the DAX reads [Lost Time], whose own filter (source.version = '0000') the SQL drops`. Only measures the rules translated on the view are known; a reference to any other is not checked.

**DIVIDE's alternate result.** `DIVIDE(a, b, 0)` is 0 on a zero or blank denominator; `a / NULLIF(b, 0)` is NULL there. Where the numerator is blank it is blank, also over a zero or blank denominator: Power BI measured so on a real model's grand total (2026-12-10), as [dax.guide](https://dax.guide/divide/) states; Microsoft's page names only the denominator. A translation (rule or LLM) of a DAX whose DIVIDE has an alternate result other than `BLANK()` must return it: as `CASE WHEN a IS NULL THEN NULL WHEN NULLIF(b, 0) IS NULL THEN 0 ELSE a / NULLIF(b, 0) END` (`sql_division.divide_sql`, the form the rules write, also for the latest-week ratio and the ratios under a removed filter) or `COALESCE(..., 0)` (accepted from the LLM; it gives 0 where both are blank). When the whole DAX is that one DIVIDE and the SQL is that one quotient, the quotient is rewritten into the first form; otherwise the guard refuses the SQL with `DIVIDE alternate result 0 dropped`. A non-constant alternate (not a DAX construct) is refused too.

**A plain `/` is guarded too, and says so.** A DAX `/` (not `DIVIDE`) with a denominator that can be zero is written `x / NULLIF(y, 0)`, the same guard as `DIVIDE` with no alternate, not `try_divide`: the codebase's one form, which keeps Databricks from raising `DIVIDE_BY_ZERO` under ANSI mode and reads the same in every quotient. The guard is the sanitizer's `sql_division.null_safe_divisions`, applied to every measure's SQL in the pipeline (rules, measure arithmetic, LLM answers); measure arithmetic also applies it where it stores its SQL. It wraps one operand (a parenthesised sum, a `CASE`, a cast), so `a * b / c` is `a * b / NULLIF(c, 0)` and `a / (b + c)` guards the sum, and it skips a denominator that is already `NULLIF(...)` or a non-zero literal (`/ 100`). A denominator it cannot read is refused (`division not NULL-guarded`). The value differs from Power BI on such a group: DAX gives Infinity (NaN for 0/0), the view gives blank, so every measure with a plain `/` whose denominator is not a non-zero literal carries the stated difference `division by zero: Power BI gives Infinity (NaN for 0/0), this view gives blank` (`stated_differences.division_difference`), and a reader of it inherits that text.

A measure whose SQL calls `MEASURE()` of a measure that is not in the view is left out by the writer with `depends on [<measure>], which is not translated`.

A measure must aggregate every column it reads. A qualified column read outside an aggregate (a scalar Power BI measure such as `CASE WHEN ... THEN dim_calendar.month ... END`) is rejected, not emitted (`sql_measure_sanitizer.detect_silent_wrong`, "a column read outside an aggregate"): Databricks would refuse the whole view with `MISSING_AGGREGATION`, which names no measure, so the healer could not remove it. Aggregates and their `FILTER (WHERE ...)` clauses are not read at the row.

A division whose denominator is not one operand the generator can guard (for example `a / NOT b` or a string) is rejected, not emitted: the guard wraps every other denominator in `NULLIF(·, 0)`, a `CASE` or a cast included, so the one it cannot read would divide by zero. The checks run again on the finished view, and the writer leaves out a measure that reads a column, join or dimension the view does not have.

**Sums and differences add as DAX does.** In DAX a blank operand of `+` or `-` counts as 0 and the result is blank only when every operand is; in SQL one NULL operand makes the result NULL, so `SUM(source.amount) FILTER (WHERE source.kind = 'A') - SUM(source.amount) FILTER (WHERE source.kind = 'B')` returned nothing for a group with no `B` rows where Power BI shows the `A` value. Every measure, from a rule, from measure arithmetic or from the LLM, is therefore written as `CASE WHEN COALESCE(a, b) IS NOT NULL THEN (COALESCE(a, 0) - COALESCE(b, 0)) END` when it is a chain of `+` and `-` whose terms are each one aggregate (`SUM`, `AVG`, `MIN`, `MAX`, `COUNT`, with or without `FILTER (WHERE ...)`), one `MEASURE()`, or a number (`sql_blank_arithmetic.py`, applied by the sanitizer next to the division guard). The same holds for such a chain in parentheses (a numerator, a denominator) or as an argument of a function. A number is never blank, so `MEASURE(a) - 1` becomes `(COALESCE(MEASURE(a), 0) - 1)`, as `BLANK - 1` is `-1` in DAX. Left as written: a product (a blank factor gives blank in DAX and NULL in SQL), a quotient (the division guard), and a chain with any other kind of term, for example `SUM(a) - SUM(b) * 2` or a chain inside a `CASE` branch.

**Filtered iterators added or subtracted.** `SUMX(FILTER(T, T[c] = "v"), T[x])` terms combined with `+` and `-`, inline or as `VAR a = CALCULATE(SUMX(FILTER(...), ...)) VAR b = ... RETURN a - b`, are translated by a rule (`dax_filtered_iterator_sums.py`) to `SUM(source.x) FILTER (WHERE source.c = 'v')` per term, combined as above. The rule is one of the exact patterns, so with `llm_first` the LLM is not asked. It applies when `T` is the view's fact and every column read is a column of `T`; a product or quotient of the variables, a variable that is anything else, and a table that is not the fact are left to the other rules or the LLM.

A filtered aggregate equals Power BI wherever the report does not itself filter or group by the filtered column: a DAX filter argument replaces the report's filter on that column, a metric view filter narrows it.

### Where each measure ends up

Every measure in `measures_json` is in a view or in `untranslatable_items` with a reason; `measures_with_dax` lists exactly the measures given (the prior-year helpers the generator adds for a measure that mixes this year and the prior year are not in it). The benchmark checks this on every model (`tests/unit/services/tools/test_ucmv_measure_accounting.py`).

- **Measure containers.** A measure on a table with no view of its own (a measure table with no rows, a mapping or slicer table with no readable source) goes on the fact its table-qualified references name: its own `Table[column]` references name that fact or a dimension, and the measures it reads name that fact. This holds when another fact has columns of the same names, which the column names alone cannot tell apart (`limitations.measure_allocation.rehomed`, basis `every table-qualified reference names this fact`).
- **Measures in no view.** A measure still homed on a table that gets no view is listed in `untranslatable_items` with category `unplaced`, the table it was homed on (`table_key`) and the reason: the table has no readable source, or is not in the input (a calculation group, a table of another model); and what its references read (more than one fact, with their names; only columns of tables with no source; no fact column). When the translator says more, its reason for the DAX follows. `limitations.measures_on_no_view` counts them per table. A measure that reads a table without a source (directly or through a measure it reads) keeps that reason. Before, these measures were only in the `none_allocated_measures` worklist, as comments.
- **Two measures with one view name.** `Order Total` and `Order_Total` both become `order_total`; the second gets `order_total_2` instead of being dropped as a duplicate of the first. A column sum with the measure's name is still merged with it.
- **A ratio of one expression to itself.** A translation that reduced to `x / NULLIF(x, 0)` (always 1) is reported as untranslated with that reason instead of being dropped.

`stats.<table>.translated` counts every measure of the view, the column sums (`base`) and the SWITCH branches included; the number of Power BI measures in the views is the benchmark record's `translated`.

---

## Two input modes

### Mode 1: API mode (pulls from PBI live)
Provide `workspace_id` + `dataset_id` + PBI credentials. Tool 86 calls the PBI APIs internally to extract measures, M-Query, and relationships.

### Mode 2: JSON mode (uses pre-extracted data)
Provide `measures_json` from Tool 73, `mquery_json` from Tool 74, `relationships_json` from Tool 75. No PBI API calls at generation time.

JSON mode is preferred for the full pipeline (each extraction tool runs separately and their outputs chain into Tool 86).

### Prior-year measures

A measure that is another calculation one year earlier is emitted as that calculation with a window:

```yaml
- name: sales_py
  expr: MEASURE(sales)
  window:
    - order: fiscper_key
      range: current
      offset: -1000
      semiadditive: last
```

Recognised in the DAX, when the whole result is shifted:

| DAX | Example |
|-----|---------|
| `SAMEPERIODLASTYEAR` | `CALCULATE([Sales], SAMEPERIODLASTYEAR(Calendar[Date]))` |
| `DATEADD` by one year (`-1 YEAR`, `-12 MONTH`, `-4 QUARTER`) | `CALCULATE([Sales], DATEADD(Calendar[Date], -1, YEAR))` |
| `PARALLELPERIOD` by `-12 MONTH` | `CALCULATE([Sales], PARALLELPERIOD(Calendar[Date], -12, MONTH))` |
| A prior-year column on the calendar | `CALCULATE([Sales], ALL(Calendar), Calendar[Date] IN VALUES(Calendar[Date_PY]))` |

The calculation without the shift is homed and translated like any other measure (rules or LLM). A measure built on prior-year measures (`[Sales PY] / [Volume PY]`) needs nothing extra.

The window orders by a dimension the generator adds to the view:

| The view has | Dimension added | One year back |
|--------------|-----------------|---------------|
| A period column with year-first keys: `fiscper` (YYYYPPP), `calmonth` / `yearmonth` (YYYYMM) | `<period>_key`: the period as a number | 1000 keys (YYYYPPP) or 100 keys (YYYYMM) |
| The calendar the DAX shifts on, joined: by `join_key_map` in the pipeline config, or by a join built from the model's relationships whose key is the shifted column | `<date>_month`: the month of the calendar date | `-1 year` |

A view with neither does not emit the measure; the reason is in the review list.

Limits:

- A prior-year measure returns a value when the query groups by that dimension and by no other time dimension (not by `fiscper` or `year` next to `fiscper_key`). Other dimensions are fine.
- A filter on another time dimension (`WHERE year = 2026`) removes the earlier year's rows, so the measure is empty. Filter on the window's dimension instead.
- A measure that mixes this year and last year in one expression (`[Sales] - CALCULATE([Sales], SAMEPERIODLASTYEAR(...))`) is not handled here. It goes to the LLM as before.

Pipeline config: `prior_year_period_steps` (for example `{"fy_period": 100}`) names further period columns and how many keys one year is. `prior_year_measures: false` turns the handling off.

### To-date and previous-period measures

The same windows carry the other time intelligence, when the whole result is that calculation:

| DAX | Window |
|-----|--------|
| `TOTALYTD`, `TOTALQTD`, `TOTALMTD` with two arguments, or `CALCULATE([x], DATESYTD(Calendar[Date]))` (also `DATESQTD`, `DATESMTD`) | To date: `cumulative` over `<date>_month` (over `<date>_day` for a month to date), then `current` over `<date>_year`, `<date>_quarter` or `<date>_month`, the period it resets in. Both dimensions are added to the view |
| `PREVIOUSMONTH`, `DATEADD` or `PARALLELPERIOD` by `-n` MONTH, QUARTER or YEAR (`PARALLELPERIOD` by MONTH only) | An offset of `-n month` on `<date>_month` (a quarter is `-3 month`, a year keeps `-1 year`) |

Refused: `PREVIOUSQUARTER` and `PREVIOUSYEAR` (the whole previous period, which at a month is not one step back), `PARALLELPERIOD` by quarter or year, and `TOTALYTD` / `DATESYTD` with a fiscal year end or a filter argument. The measure stays untranslated, and the review list gives the reason. The date must be a joined calendar, as for prior-year measures. A shift on a column that is not a date (`DATEADD(Fact[amount], -1, YEAR)`, `SAMEPERIODLASTYEAR` or `DATESYTD` on a measure column) is refused the same way, whatever period the view has: a window steps back through the calendar's dates, and the review list names the column. A column counts as a date when it is joined as the calendar's date or is named as one (`Date`, `OrderDate`, `DateKey`).

Query-time requirements, checked live on a daily fact with a joined calendar (the view's values against the DAX set semantics in SQL):

- To-date measures: group by the month (a month to date: by the day). Year, quarter and month to date match DAX grouped by month and by year; quarter to date also by quarter, and month to date by day. Year to date grouped by quarter is not the DAX value: it returns the quarter, not the year to date.
- Previous month, quarter and year: group by the month and by no coarser time dimension. Grouped by quarter or year, they return a value that is not the previous period.
- A filter on the year (`WHERE year = 2024`) removes the earlier year's rows, so the first months of that year are empty. A filter on the month does not.
- Two time dimensions in one query (month and year, month and quarter) are fine.
- Without any date dimension the value is taken at the latest period. It was not checked against DAX; do not use it without a date dimension.
- A measure built on one of these (`[Sales] - [Sales PM]`) carries the same requirement, which its own comment does not repeat.
- The first period of the data is empty for a previous-period measure, as DAX is blank there.

With `enable_reconciliation`, prior-year measures are compared in a second pass: the metric view grouped by the window's dimension, Power BI by the period column of the measure's calendar (`shifted_time_dimension` in the mapping, `time_shifted: true` on the measure). Power BI returns the earlier value only when grouped by that calendar. If the second pass fails, the other measures are still compared and these are listed as not compared.

Periods the metric view has and Power BI returns no row for (history before the model's calendar starts, rows the refresh does not load) are not compared: there is nothing to compare them with. Each view's report counts them under `periods_not_in_power_bi` (`periods`, `first`, `last`), and `review_summary` carries the same. When the two sides share no period at all, nothing is left out, so a period format that does not match stays visible.

### CALCULATE filters that replace a dimension

A boolean or `IN` filter argument of `CALCULATE` replaces the query's filter on that column. `CALCULATE(SUM(Fact[a]), Fact[b] = 1)` and `CALCULATE(SUM(Fact[a]), Fact[b] IN {1, 2})` show the same value on every row, whatever the query groups or slices by `b`. `FILTER(Fact, ...)` and `KEEPFILTERS(...)` intersect with the query, as the SQL does, and are not replacing filters.

The rule, per measure (`replacing_filters.py`, placed by `context_removal.replacing_windows`):

- A replacing filter on a column the view exposes as a dimension (directly, or as the expression of a dimension such as `source.b` or a joined `calendar.year`) is emitted as the filtered aggregate plus `window: - order: <dimension>` / `range: all`. The window ignores the query's grouping and filter on that dimension, which is what the replaced filter does. The measure gets no caveat.
- The measure must be one aggregate (`SUM`, `COUNT`, ... with an optional `FILTER (WHERE ...)`), and carry no other window. A ratio that divides two replacing filters, or a measure with a prior-year or to-date window, keeps the caveat: `replacing filter: Power BI's filter on b replaces the query's filter on it. Grouped or filtered by b, Power BI shows this value on every row; this view shows it only where b matches.` The measure also carries it as its `stated_difference` (`stated_differences.replacing_difference`), so a record does not count it as exact. This holds for a rule's SQL and for a model's answer alike: both are judged from the DAX.
- A measure whose DAX has `KEEPFILTERS` is not a replacing filter (`keep_filters`): its aggregate already intersects with the query, so it gets neither the window nor the caveat.
- A replacing filter on a column that is not a dimension of the view has no caveat: the view has no grouping on it, and the one value is the one the view shows.
- A replacing filter whose dimension emission drops (read mode) is still windowed: `yaml_known_columns` keeps a dimension that a `range: all` window orders by, since the DAX names it.

Probed (scratch schema, synthetic rows, the Databricks SQL engine; see "Live probes" below): a single replacing filter on a fact dimension and on a joined dimension, grouped by that dimension, filtered on it, grouped by another dimension, filtered on another, with two replacing filters on two dimensions, and with an `IN` list. All matched the hand-written DAX result. **Not probed:** a replacing filter combined with a prior-year or to-date window on the same measure, and a measure with two replacing filters where one is joined and the other is not.

### CALCULATE filters that remove the context

`CALCULATE([M], ALL(Dim[col]))`, `ALL(Dim)`, `REMOVEFILTERS(...)` ask for the value of `M` over every member of the removed dimension (`context_removal.py`). A metric view has no such filter. A window does: `range: all` is the entire partition, and it ignores the query's grouping and filter on the dimension it orders by. The Databricks documentation says it for the `all` range ("entire partition") and for date-like fields: "The range: all spec makes those fields ignored during window construction, as intended, when a query groups or filters on them" (https://docs.databricks.com/aws/en/metric-views/data-modeling/window-measures).

So a removal is the measure's aggregate plus one `range: all` window per removed dimension:

- the removed column is a dimension of the view: the window orders by it;
- no dimension of the view reads the removed table or column: a query cannot filter the view on it, so the removal changes nothing and the measure is emitted as its own aggregate, with no window;
- a month level (`ALL('Calendar'[Date].[Month])`) is a window over the view's month dimension (the `DATE_TRUNC('MONTH', calendar.Date)` a prior-year measure already has); with no such dimension it is not translated;
- the measure must be one aggregate. It may read another measure of the view (`MEASURE(net_sales)` with the window), which is the same reference a prior-year measure uses. A ratio of aggregates is not windowed as one measure: it is translated as the ratio of its leaves' helpers (see "Ratio under a removed context" below). A sum of measures, or a removal inside a larger expression, is not translated, with the reason;
- an ALL with a row filter alongside (`CALCULATE([M], ALL(Store[Type]), Sales[status] = "Sold")`) resolves `M` with the row filter (`_resolve_measure_ref`), which the offline run cannot do without the pipeline-config's `measure_resolutions`.

**Not translated:** `ALLSELECTED(T[c])` removes the visual's grouping on `T[c]` but keeps the report's selections on it. A `range: all` window removes both (the probe below: `WHERE region = 'North'` with `range: all` over region returns the all-region value), so the window is `ALL`, not `ALLSELECTED`. No construct of the view was found that ignores the grouping and keeps the filter (public documentation of the window ranges: `all`, `cumulative`, `current`, `trailing`, `leading`, https://docs.databricks.com/aws/en/metric-views/data-modeling/window-measures; none of them is filter-respecting). The reason says exactly this. With `approximations: label` (the default) the rule reads it as `ALL` instead and places it as a labelled approximation; see "Approximations" below.

Interactions with the other windows: a removal over a measure that is a window already (a prior-year or to-date measure) is not placed; a removal's `range: all` next to an offset or cumulative window on the same measure was probed and matches the DAX value (see below), but the translator does not build that combination yet.

**The same treatment for a model's answer.** Under the LLM translation the rules run only their fast path, so a removal reaches the model. Its answer is judged from the DAX, as a rule's SQL is: a whole measure `CALCULATE(<aggregate or measure>, <filters>)` whose filters remove context gets the removed targets from the DAX (`context_removal.whole_dax_removal`), so the window is placed over the view's dimension as for a rule. A predicate the answer keeps on a removed column is refused (`answer_keeps_removed`). A removal inside a larger expression is not derived, and its answer keeps the sanitizer's refusal. The prompt says a removal is not a reason to decline (`WINDOW_INSTRUCTIONS`).

### Share of a total

`DIVIDE([M], CALCULATE([M], ALL(Dim[col])))` (`share_of_total.py`) is the ratio of `M` and a helper measure `<m>_all` that is `M` over the removed dimension: `MEASURE(m) / NULLIF(MEASURE(m_all), 0)`. The helper carries the `range: all` window and `helper_of` the ratio, so reconciliation does not compare it on its own. It is placed only when the removed column is a dimension of the view; a removal the view cannot place (no dimension reads the table) is not a share and stays untranslated. Probed live on a scratch view (grouped by the dimension, filtered on it, and ungrouped): the shares agree with the plain-SQL shares of the source table.

### Ratio under a removed context

`CALCULATE(<arithmetic>, ALL(Dim[col]))` (`ratio_under_removal.py`) where the arithmetic is `+ - * /`, `DIVIDE` (two or three arguments), `ROUND` with a literal digit count, numeric literals, and `SUM`/`MIN`/`MAX` of a column, or view measures that are one aggregate or are such arithmetic themselves (expanded from their DAX). DAX evaluates the whole ratio in the modified context, so its value is the same arithmetic over each leaf in that context. Each leaf gets a `range: all` helper (`<leaf>_all`, the share helper's name and window, reused when equal) and the measure is the arithmetic over `MEASURE(<leaf>_all)`. One aggregate under a removal is not a ratio and stays with the window of `context_removal.py`. The removed dimension must be a view dimension, as for a share; otherwise the rules' reason stands.

Emitted for `Total Return Rate` of the Microsoft sample (`CALCULATE([Return Rate], ALL('Calendar'[Date].[Month]))`, with `Return Rate = DIVIDE(ROUND(DIVIDE([Returns], SUM(Sales[Amount]), 0) * 100, 0), 100, 0)`), the helpers `returns_all` (`SUM(CASE WHEN source.Status = 'Returned' THEN source.Amount END)`) and `amount_all` (`SUM(source.Amount)`), both `window: - order: Date_month / range: all`, and the measure `total_return_rate`: `CASE WHEN MEASURE(returns_all) IS NULL THEN NULL WHEN NULLIF(MEASURE(amount_all), 0) IS NULL THEN 0 ELSE MEASURE(returns_all) / NULLIF(MEASURE(amount_all), 0) END`, inside the `ROUND(... * 100, 0) / 100`.

Probed live (scratch schema, synthetic sales: two regions, two months, a `Returned` status; the exact emitted expression, against plain SQL that applies the ROUND per group):

| Query | Value |
|---|---|
| grouped by the removed dimension (region) | 0.1 for North and for South: the total ratio |
| grouped by another dimension (month) | 0.09 Jan, 0.1 Feb: the ratio of all regions in that month |
| filtered on the removed dimension, no grouping | 0.1 (the filter does not reach the value) |
| filtered on the removed dimension, grouped by it | 0.1 |
| no grouping, no filter | 0.1 |

The bare ratio `MEASURE(returns_all) / NULLIF(MEASURE(amount_all), 0)` (without ROUND) agreed with `SUM(CASE ...) / SUM(amount)` on the source in each shape. Reconciliation does not compare a helper on its own (`helper_of`).

**Row expressions in a SUMX.** `SUMX(T, <+ - * over T's columns and numbers>)` of the measure's own fact is the SUM of the row SQL (`dax_sumx_terms.match_sumx_row`). A division or a function in the row is not matched; `SUMX` over another table is refused.

**Ranking (`RANKX`) is not translated.** The engine accepts `RANK() OVER (ORDER BY SUM(...))` in a measure, but it ranks the rows of the query, not the members of the dimension: filtered to one region, the ranks change, and grouped by two dimensions the ranked set is the cells. `RANKX(ALL(Product[Product]), [M])` ranks the members, so there is no faithful view form. The reason in the migration report says so.

### Live probes

Run on a scratch schema in the workspace of the probe (synthetic tables: a fact with region, product, amount and a joined segment, and a dimension table), then dropped. Each query was compared with hand-written SQL on the same rows. Match means the same rows and values (a NULL row is the same as an absent row where the DAX filter removes the group).

| Query shape | Measure | Match |
|---|---|---|
| group by the removed dimension | `range: all` on region | yes |
| group by another dimension | `range: all` on region | yes |
| filter on the removed dimension, no grouping | `range: all` on region | yes (the filter does not reach the value) |
| filter on another dimension, no grouping | `range: all` on region | yes |
| no grouping, no filter | `range: all` on region | yes |
| two removed dimensions, grouped by one of them, filtered on the other | two `range: all` windows | yes |
| removed joined dimension, grouped by another dimension | `range: all` on the joined segment | yes |
| removed joined dimension, filtered on it, grouped by another | `range: all` on segment | yes (groups come from the filtered rows, values do not) |
| group by a joined dimension | `range: all` on segment | yes |
| grouped by two dimensions, removed one | `range: all` on region | yes |
| share of total `MEASURE(total) / MEASURE(all_region)`, grouped | ratio of a measure and its windowed copy | yes |
| share of total, filtered on another dimension | ratio, as above | yes |
| `range: all` + `current` with `offset: -1` on a month index | two windows | yes |
| `range: all` + `cumulative` on a month index | two windows | yes |
| replacing filter on a dimension, grouped by it | `SUM(... FILTER (WHERE region = 'North'))`, `range: all` on region | yes |
| replacing filter, filtered on the same dimension | as above | yes |
| replacing filter on a joined dimension, grouped by it | `range: all` on segment | yes |
| two replacing filters, no grouping | two `range: all` windows | yes |
| replacing filter with `IN` list | `range: all` on region | yes |
| `range: all` over `MEASURE(x)` | a reference to a view measure | yes |
| `RANK() OVER` in a measure, filtered | rank | no: ranks the query's rows |

The probes also settled three points that the design depends on: a `range: all` window ignores a filter on its own dimension (rows still come from the other filters), a window over a derived dimension (`DATE_TRUNC`) works as over a column, and a `MEASURE()` reference can carry a `range: all` window.

### What-if parameters (parameter route, default)

A what-if parameter is a disconnected table of numbers (`GENERATESERIES`), read by a measure with `SELECTEDVALUE('Param'[Param])`. A metric view has no slicer. The option `what_if_values` (also the config key) maps a parameter table (or `Table[column]`) to a number. Precedence for the default: the supplied value; else the `SELECTEDVALUE` alternate when it is a number (`SELECTEDVALUE(T[c], 3)`, what the DAX returns when nothing is selected); else the read stays and the measure is a gap whose reason names the option. A table with a relationship to the model is a slicer on a dimension and is not rewritten. A text selector keeps the rules' reason (see `slicer_parameters`).

Under `what_if_mode` = `parameter` (the default), the value becomes a metric view parameter. Public documentation: "Use parameters with metric views" (https://docs.databricks.com/aws/en/uc-semantics/metric-views/use-parameters, read 2026-12-08): a top-level `parameters:` block with `name` and `data_type` (`default` optional); a view with a parameter cannot be materialized; parameters need Databricks Runtime 18.2 or above; a query passes a value as a named or positional argument, `FROM <catalog>.<schema>.<view>(<name> => <value>)`, and a plain `FROM <view>` uses the defaults. A parameter with no default makes a plain query fail (`METRIC_VIEW_REQUIRED_PARAMETER_NOT_FOUND`), which is why a what-if with no value stays a gap.

Emitted for `{"% Return Rate": 25}` on `sales_returns_sample` (the parameter is the default; the measure reads it by name):

```yaml
parameters:
  # % Return Rate[% Return Rate]: what-if value, default 25; passed at query time
  - name: what_if_return_rate
    data_type: double
    default: 25
...
  - name: wif_adjusted_net_sales
    expr: (SUM(source.Unit)*MEASURE(wif_price_per_unit))-CASE WHEN NULLIF(1, 0) IS NULL THEN 0 ELSE (SUM(source.Unit)*((what_if_return_rate)/100)) END*MEASURE(wif_price_per_unit)
```

The parameter name is `what_if_` and the column's words (a second parameter of the same name gets a numeric suffix); at most nine parameters per model. Each measure's comment carries the name, the default and the query form. Query with a value (live, workspace DBR 18.2 or above, probe schema not kept):

```sql
SELECT store, MEASURE(wif_adj_units) AS a
FROM main.sales.v_emitted_whatif(what_if_return_rate => 30)
GROUP BY store;
```

The probe (`sales_rr`: store s1 Unit 10 and 30, s2 Unit 60): the default gave 25 for the total (hand SQL `SUM(Unit)*0.25` = 25), `=> 30` gave 30, grouped by store at 30 gave s1 12 and s2 18 (hand SQL 12 and 18), `WHERE store = 's1'` at 10 gave 4 (hand SQL 4). A window measure in the same parameterised view works, with or without the argument. A parameter-only measure (`SELECTEDVALUE(T[c])/100`) is a view measure `(what_if_return_rate)/100`, and its dependents read it inline.

Constant route: `what_if_mode` = `constant` fixes the value in the measures (`expr: 0.25`), not interactive, the measure's comment says `fixed at <value>`. Use it when the workspace runtime is below 18.2.

With the LLM translation on, the value is still decided here. A measure that is only the parameter's value (`SELECTEDVALUE('Param'[Param])/100`) is not sent to the model, with a value (this route translates it) or without one (it stays a gap whose reason names the option): `what_if_values.held_from_llm`. A measure that reads the parameter inside a larger expression is sent with the parameter written as a name in its DAX, `what_if_parameter_<n>`, and the prompt says it is a parameter of the view to be written verbatim (`what_if_parameter_route.sentinels_to_tokens`, `TOKEN_RULE`). The name in the answer (also as `source.what_if_parameter_<n>` or `MEASURE(what_if_parameter_<n>)`) is mapped back and becomes the view's parameter. The model is not shown the internal placeholder number: shown a number it computed with it (`1 + 0.912345678911/100` came back as `1.00912345678911`, on the real endpoint, every time). An answer that still computes the parameter into a number, leaves it out or names one its DAX does not read is refused (`sentinel_violation`).

The migration report has a "What-if parameters" table (each parameter, its default and source, the query form, the measures that read it, and the measures that depend on it), and `limitations.what_if_parameters` carries the same record. The original DAX is kept for the fingerprint, and the answer's DAX fields show the original text, not the rewritten one.

Probed live: `expr: 0.25` (a bare literal) as a measure expression was accepted and queried (`MEASURE(lit)` returned 0.25 by region). The metric-view syntax page says a measure must contain an aggregate function; the engine accepted the literal anyway.

### Measures that read a slicer or parameter

A metric view has no visual context and no slicer. Under the option `selection_measures` = `parameter` (the default) three shapes are translated into a parameterised view, and each translation carries a `stated_difference` that says under which query it equals Power BI (`selection_measures.py`, `slicer_parameters.py`, `selection_grouping.py`):

| Shape | Translation | Stated difference |
|-------|-------------|-------------------|
| A reader of a disconnected slicer table, `SELECTEDVALUE(Sel[c] [, alt])` (no relationship to the model) | A `string` parameter named from the column (`sel_c`, snake case, a numeric suffix on a clash). Default: the alternate when the DAX gives one, else `''` for "nothing selected"; a read without an alternate is `NULLIF(sel_c, '')`, BLANK as in Power BI. A numeric selector (its choice compares it with number literals: `SWITCH(SELECTEDVALUE(Sel[k]), 1, ...)`, `SWITCH(TRUE(), a = 1, ...)` over a VAR `a`, `IF(a = 2, ...)`) is an `int` parameter (`double` when an option has a fraction), written as a bare number. Its default is the alternate when the DAX gives one; with no alternate it is `-1` (or the next negative number that no option carries), a value no choice takes, so the ELSE branch (or BLANK) answers as Power BI's BLANK does, and a bare read is `NULLIF(sel_k, -1)`. A numeric selector read anywhere other than a SWITCH or IF on it is declined. | `selection: equals Power BI when the report's slicer on Sel[c] has the value passed as sel_c; with no value passed it is Power BI's result with nothing selected` (with an alternate: `..., where SELECTEDVALUE returns its alternate 'X'`). |
| A measure picked by a slicer value, `SWITCH(SELECTEDVALUE(Sel[Metric]), "A", [MA], "B", [MB], [MD])` (also `SWITCH(TRUE(), Sel = "A", ...)` and `IF`) | `CASE sel_metric WHEN 'A' THEN <MA> WHEN 'B' THEN <MB> ELSE <MD> END`. The cases are listed on the parameter (comment of the `parameters:` entry; a metric view parameter has no allowed-values field). With no value passed the view gives the DAX default branch, which is what Power BI gives with nothing selected. | As above, with the cases: `(the cases 'A', 'B')`. |
| A switch on the query's filters: `SWITCH(TRUE(), <test>, A, ..., C)` or `IF(<test>, A, C)`, each test one `ISFILTERED` / `HASONEVALUE` / `ISINSCOPE` of a column or table, or `NOT` of one | Every branch translates: one `int` parameter per test (`isinscope_customers_segment`), default `0`, and `CASE WHEN isinscope_customers_segment = 1 THEN A ... ELSE C END`. A caller who groups by the column passes `=> 1`. A branch does not translate: the measure is the branch Power BI takes when every test is false (the grand total). The grand-total branch is BLANK: a gap. | Parameter: `selection: a metric view cannot test the query's filters; with every parameter at its default 0 this equals Power BI where the query does not group by Customers[Segment] (the grand total, ...). Elsewhere Power BI takes another branch: where the query groups by Customers[Segment], pass isinscope_customers_segment => 1`. Grand total: `selection: the branch Power BI takes at the grand total; equals Power BI where ...; Elsewhere Power BI returns another branch, not translated here: <branch> (taken where ...)`. |

What a test is at its default is never derived from data. `HASONEVALUE(T[c])` is not written as `COUNT(DISTINCT c) = 1`: on a column that is NULL on every row that is true at the grand total, where Power BI's test is false, so the "one value" branch would be taken at the total (seen in another tool's output on a production model, four measures). Under `parameter`, a translation of a measure that tests the query's filters that does not come from this route (an LLM answer) is not kept.

A measure that reads one of these by arithmetic (`[Picked Metric] * 2`) is translated once its base is (`selection_measures.resolve_dependents`), and carries the base's difference: `selection: through [Picked Metric]: equals Power BI when ...` (after its own difference, when it has one; `inherit_differences`, the last helper pass).

The option does not depend on read mode (`read_from_source_layer`): the plan reads the measures and the relationships, not the views' sources, and the parameters are bare names that the source-column guard does not check. On a made-up model the measures, parameters and `limitations.slicer_parameters` are the same in both modes (`test_ucmv_read_mode_features.py`).

**Default `parameter`, and why.** A plain query of the view (no arguments) gives Power BI's value with nothing selected, or at the grand total, which is what the report shows before a user touches a slicer; every measure says so in its comment and in the benchmark record, which counts it as translated with a stated difference, not exact. The cost: a view with a parameter cannot be materialized and needs a warehouse on DBR 18.2 or above (the same as the what-if default, `what_if_mode: parameter`). Set `selection_measures: off` for older runtimes or a materialized view.

"Nothing selected" is the empty text, not NULL: the public documentation ("Use parameters with metric views" and the YAML reference, docs.databricks.com, read 2026-12-10) lists `name`, `data_type` (`double`, `int`, `string`, `date` as examples) and an optional `default` that "must be castable to `data_type`", and does not say that a NULL default is accepted. An option that is the empty text is refused for that reason.

Not translated this way, each a gap with its reason (`limitations.slicer_parameters`):

- a test inside an expression (`[M] * IF(ISFILTERED(...), 1, 2)`), a `NOT` of a compound condition, a test of something other than a column or table, a condition on a measure's value (`ISBLANK([M])`). A switch or `IF` whose conditions are tests combined with `&&` / `||` / `NOT` and parentheses IS translated: each test is a parameter and the condition is a `CASE WHEN` over them (`(p1 = 1 AND p2 = 0)`); the stated difference names each test and the default. A metric view has no query context to introspect, so the refusals above stay gaps and their reasons say so;
- a `SELECTEDVALUE` of a table with a relationship to the model (a dimension: grouped by that column, Power BI gives each row's value, and the parameter would not filter the fact);
- a selector that no literal is compared with and that has no alternate (a selector nothing compares is not a parameter), a selector compared with text and with numbers, a numeric selector read outside a SWITCH or IF on it, a selector read with different alternates in one view (one parameter has one default), any selector when the run has no relationships. A `SELECTEDVALUE` that only a variable no branch uses reads (a label) is not a read of the result: it neither becomes a parameter nor refuses the measure. A numeric what-if (a read with a supplied value or an alternate) is still the what-if route, which runs first;
- a measure whose table has no view, a branch the rules do not translate (with `use_llm_fallback`, the LLM may translate a slicer reader; never a test of the query's filters).

With the LLM fallback on, a measure the LLM declined while the selection measure it reads was still unplaced gets one more offer after the view's selection measures are placed (`slicer_reoffer.py`, `reoffer_placed_readers`): only the declined measures whose DAX reads a measure placed in that pass, in one batch call with no retry of its own. A translated reader inherits the placed measure's stated difference through `[Name]`, as the arithmetic readers do. Off without `use_llm_fallback`.

A measure that reads a measure placed by the selection route through a comparison, `IF([X] > 0, A, B)`, is re-offered once that measure is placed (`selection_readers.py`): `>`, `<`, `>=`, `<=` with a BLANK read as 0 as DAX reads it, and its branches composed from measures of the view. An `=` or `<>` over a measure is held as a gap, because DAX reads BLANK as 0 there and a SQL form would not. It inherits the selection's stated difference through `[X]`.

With `selection_measures: off` (or the old `slicer_parameters: false`) the measures stay as described below:

| Shape | Handling |
|-------|----------|
| Display dispatch: a `SWITCH` or `IF` over the selection that returns one of several measures, a format, or a label | Left untranslated. Classed `display_layer` and excluded from the comparison. |
| The selection is read but the result never uses it (the variable is unused, or the code that used it is commented out) | Left untranslated for now. Ignoring the unused read would be correct, but no measure in the extracts seen so far becomes translatable from it. |
| The selection changes which rows are summed (a period picked on a calendar, a precedence over several slicers) | Left untranslated. One measure cannot express it. |
| The selection is a scalar multiplier over a small table of known options | Not generated. The correct shape is one measure per option (`<name>_<option>`), compared with `pbi_kind: switch`. It also needs the measures that consume the scalar expanded per option. |

See also "Slicer selections as metric view parameters" under [Configuration](#configuration).

Known issue: `derive_switch_decompositions` (`services/powerbi/switch_decomposition.py`) collapses a `SELECTEDVALUE` + `SWITCH` into a single measure when at most one branch resolves to SQL (`len(distinct) <= 1`). The unresolved options then answer with that one branch's value. A dispatcher with unresolved branches should emit only the resolved options, with the others left out and reported.

### Cross-fact measures (combined source)

A measure whose DAX reads columns of two fact tables cannot sit on one metric view. Inside the reconciliation loop, the generator builds one **combined source** per pair of facts those measures need: a `UNION ALL` of the two facts' source views, each projected to the shared grain (the group-by columns both facts have), with each fact's measure columns `NULL` in the other arm. The measures are translated on it like any other measure, and the view is a normal entry in the output (YAML, resolved measures, source-layer DDL, comparison).

```sql
CREATE OR REPLACE VIEW cat.sch.src_combined_fact_a_fact_b AS
SELECT CalMonth, Region, Amount, NULL AS Budget FROM cat.sch.src_fact_a
UNION ALL
SELECT CalMonth, Region, NULL AS Amount, Budget FROM cat.sch.src_fact_b
```

Why the union is exact for the measures it accepts: it adds rows and never joins, so no row is multiplied; a column is filled only by its own fact, and every SQL aggregate ignores `NULL`, so `SUM`, `AVG`, `COUNT`, `MIN`, `MAX` and `DISTINCTCOUNT` of a fact column equal the same aggregate over that fact alone. A ratio of such aggregates is exact too.

Which measures go on a pair's view: the measure and every measure it references (a ratio of two single-fact measures is the usual shape), when together they read exactly two facts through table-qualified references (`FactA[x]`) and every column resolves on its fact's source view. A column both facts have outside the shared grain is exposed once per fact as `<col>__<fact>`, and the measures' references are rewritten to match. A dimension both facts join under the same dimension column is conformed: each arm exposes its own key under one name, and the view declares the join once, only when a member reads the dimension.

Not accepted (the reason is in the review list and names the facts and the column): row counts (`COUNTROWS`, `COUNT(*)`) and row iterators (`SUMX` and similar), filter context (`FILTER`, `ALL`, time intelligence, selectors; a `CALCULATE([m])` wrapper is accepted, and so is a `CALCULATE` whose filters are literal predicates on a conformed dimension, although the rule-based translator has no pattern for that one, so it is reported and not written), related lookups, a dimension only one fact joins, unqualified or unknown columns, three or more facts, two facts that share no grain column, and a shared grain without a period column and a second column (the view could not be compared).

In the comparison, the combined view's Power BI side is bound to its first fact (`pbi_fact_table`, fact filters, dimensions; carried in `limitations.combined_views`), and its plain column aggregates are not compared.

The shared grain becomes the view's dimensions. Each fact's source view already carries its Power Query filters and transformations, so the other fact's filters apply to its arm.

Requires `read_from_source_layer`. Pipeline config: `cross_table_union_sources: true` turns it on (default off: the combined source has not been deployed and compared on a real model yet). Only the reconciliation loop runs it, so it has no effect offline.

Limits:

- A measure that is also translated on its own fact view stays there, so it appears on both views. Each view is compared on its own.
- Columns of unparsed tables are unknown to the generator, so a measure that reads one is not accepted. On a model with unparsed tables this is the usual reason nothing is combined.

### Measures over several facts (`multi_fact_views`)

Pipeline config key `multi_fact_views` (in `config_json`): `off` (default) or `conformed`. Off, nothing changes; the offline benchmark output is identical. With `conformed`, each group of facts that measures over several facts connect gets one more view, `multi_fact_<fact>_<fact>…`; the facts' own views are not changed. It runs offline, in read mode and outside it, and needs no reconciliation (unlike `cross_table_union_sources` above, which is limited to two facts at their shared grain).

Typical measures: `[A] + [B]`, `DIVIDE([A], [B])` and `[A] - SUM(Fact2[x])` with `A` on one fact and `B` on another, and `SWITCH(SELECTEDVALUE(Selector[c]), "x", [A], "y", [B])`.

How the view is built (`multi_fact_views.py`, `multi_fact_builder.py`, `multi_fact_sql.py`):

- **Source.** A `UNION ALL` of the facts' rows, inline in the view's `source:`. Each arm reads what the fact's own view reads, such as its source table, its source query or (in read mode) its source view, with its view filter. It tags each row with its fact in `kasal_fact`. Each fact's columns keep their names; a column another fact does not have is `NULL` in that arm. Nothing is joined or pre-aggregated, so no row is multiplied.
- **Joins.** Every dimension join of the facts is declared once, keyed by a union column of its own (`kasal_<alias>_key`). The arm of each fact that joins that dimension table on the same dimension column fills the key (the dimension is conformed for those facts); the other arms leave it `NULL`. A dimension therefore filters only the facts related to it, as the relationships do in Power BI. The view keeps the dimensions the facts' views write.
- **Measures.** Every aggregate reads its own fact's rows only: `SUM(source.amount) FILTER (WHERE kasal_fact = 'Orders')`. A measure of a fact's view is copied with only that filter added, so sums, `COUNT(*)`, `MAX` and distinct counts aggregate the same raw rows as on the fact's view. A non-additive aggregate stays exact. A combining measure is translated by the normal translator; its references become `MEASURE()` of the copies, placed before it. Each aggregate it writes itself is tagged with the one fact whose columns it reads.
- **Selection measures.** On this view, the selection planner (`selection_measures`) allows a branch that reads any fact of the group (`cross_fact_reason` with the group's facts). A branch that is a measure reference becomes `MEASURE()` of the fact's measure. On every other view a branch from another fact is still declined.

```yaml
source: |-
  SELECT 'Returns' AS kasal_fact, f.`return_quantity` AS `return_quantity`, NULL AS `quantity`,
         f.`store_id` AS `kasal_store_key`, f.`return_date` AS `kasal_calendar_key`
  FROM `cat`.`sch`.`returns` AS f
  UNION ALL
  SELECT 'Sales' AS kasal_fact, NULL AS `return_quantity`, f.`quantity` AS `quantity`,
         f.`store_id` AS `kasal_store_key`, f.`order_date` AS `kasal_calendar_key`
  FROM `cat`.`sch`.`sales` AS f
joins:
  - name: calendar
    source: cat.sch.calendar
    "on": source.kasal_calendar_key = calendar.date
measures:
  - name: units_sold
    expr: SUM(source.quantity) FILTER (WHERE kasal_fact = 'Sales')
  - name: returned_units
    expr: SUM(source.return_quantity) FILTER (WHERE kasal_fact = 'Returns')
  - name: return_rate
    expr: MEASURE(returned_units) / NULLIF(MEASURE(units_sold), 0)
```

**When it equals Power BI.** Grouped and filtered by dimensions that reach every fact a measure reads, each part is filtered as Power BI filters it, so the measure equals Power BI. A dimension that reaches only some of those facts differs. For example, `channel` is a column of Sales only, so a Sales-and-Returns measure grouped by channel has a blank Returns part. Power BI shows that part unfiltered (the Returns total on every channel). The view puts it on the row of no channel. Every measure on the view that has such a dimension says so in its `stated_difference`, naming the dimensions and the facts they do not reach. A measure with none is exact for every query.

**A dimension with a view of its own is still a dimension** (`multi_fact_dimensions.py`). A calendar gets a view when measures are homed on it (`Months in Context = MAX(Calendar[month])`, or wrapper KPIs filed on the date table). Taken as a fact, it joins nothing, so any measure that read it "shared no conformed dimension" with the facts it filters. For the grouping, a table with a view is a dimension, not a fact, when:

- Power BI marks it as a date table (`dataCategory: Time`; the config generator writes these tables to the pipeline config key `date_tables`), or a time-intelligence function reads its column (`SAMEPERIODLASTYEAR('Calendar'[Date])`, the date argument of `TOTALYTD`, the prior-year calendar) and it is the many side of no relationship. A fact's own date column in a time-intelligence call does not count. The config generator's fiscal-calendar guess is not used, because it also matches facts.
- Or it is the one side of the model's many-to-one relationships from other tables with a view, and the many side of none (relationships to a date table or to an automatic `LocalDateTable_*` do not count). A header table that its lines relate to, or a snowflake level, stays a fact.

Such a table keeps its own view and its own measures. A measure homed on it that reads facts is a measure of those facts and goes to their combined view (as any measure over several facts, only when no view already translates it). An aggregate that reads only the columns of a dimension every fact of the group joins (`MAX(calendar.month)`) reads every fact's rows. It states that it reads the dimension's values on the facts' rows, so a dimension row that no fact has is left out (Power BI reads the dimension's own rows). Measures that use it state the same. `limitations.multi_fact_views.dimensions` lists these tables with the reason for each.

**A table related to nothing is neither fact nor dimension** (`multi_fact_totals.py`). Examples are a disconnected daily calendar, or a table whose only relationship is to an automatic `LocalDateTable_*`. Such a table filters no fact, so in DAX an aggregate over it is its grand total (within its own Power Query), whatever the query groups by. A measure that reads two facts and that table reads the two facts. On their combined view, each plain aggregate over the table (`COUNTROWS(Daily)`, `MAX(Daily[month])`, also inside a measure homed on it) is written the way `disconnected_totals` writes it on a single-fact view: `MAX(source._kasal_total_<table>_<column>_<aggregate>)`. The union is wrapped once with a scalar subquery per total (in read mode, over the table's source view). Every arm's rows therefore carry the value, and the aggregate has no `kasal_fact` filter. That is exact, with no stated difference. An aggregate that `CALCULATE` filters on that table's own columns (`CALCULATE(MAX(Daily[month]), Daily[flag] = "Current Date")`) is a constant too: its total has that `WHERE` (see the filtered totals below). A filter that depends on the query is refused, and the measure goes to the view's untranslated list with the reason. `limitations.multi_fact_views.disconnected` lists these tables. When the model's relationships are not known, no table counts as disconnected.

**Refused, with the reason.**

- A measure whose facts share no conformed dimension stays a gap in the combined view; with `approximations: label` the rule in "Approximations" (`cross_fact_parts.py`) places it on its main fact when each other fact shares a key with it. Its reason ("share no conformed dimension") is in `limitations.multi_fact_views.refused`; when the measure is in no view, the reason is also in its review reason. The reason names a fact that joins no dimension table at all. It also says when the facts all join one table but on different columns of it (one on the date, one on the period): a combined view has one key per join, so that case is still refused.
- On the view, some measures go to its untranslated list with the reason:
  - a measure that reads a measure name two facts define differently;
  - an aggregate that reads no fact column (a `COUNT(*)` written by the combining measure itself);
  - an aggregate that reads a column several facts have (`company_code` in both).
- A measure that a fact's view already translates is not moved.
- A group holds at most `MAX_FACTS_PER_VIEW` (8) facts. Measures chained through a shared dimension used to merge their facts into one group (a 19-fact view with 263 dimensions, refused by the warehouse). Above the cap the group is split: each measure gets a view over the facts it reads (measures reading the same facts share one), and a measure that reads more facts than a view holds is refused with that reason. The cap is a judgement, not a measured warehouse limit.

**Written, and no empty view** (`multi_fact_projection.py`). The combining measures are spelled as the union's columns: a translation that names a fact column in the DAX's case (`source.Y` over the column `y`) is written as the union projects it, since the writer compares names case-sensitively and dropped such a measure. The writer's check then runs on the combined view as on every other view: a combining measure it would leave out moves to the view's untranslated list with the writer's reason, and a view with no combining measure left is not generated and not listed (its measures are in no view, each with its reason).

**Join keys.** Each conformed join's key is a dimension of the combined view under the fact-side name the single-fact views use (`comp_code`, read as `dim_geo.comp_code` through the join), unless a dimension already reads it.

**Joined columns in read mode** (`join_detector.py`). A configured dimension column of a joined table reads the real column of its source-layer view when the run knows the view's columns: `month_name` reads `MonthName` (case and underscores are ignored when matching), `rescued_data` reads Auto Loader's `_rescued_data`. A configured column the view does not have is left out and logged, instead of failing the deploy with FIELD_NOT_FOUND.

**Snowflake chains** (`multi_fact_chains.py`). A fact that joins a table P which relates many to one to a dimension U reaches U through P, as Power BI filters it. Such a fact counts as joining U, when every link is an active many-to-one relationship and U is a join of some fact of the group. Its part of the combined view reads U's key through a LEFT OUTER join to P written inside that part, so U stays one join with one key column. One hop only; a reversed or inactive link is no chain.

The output lists each view's facts, measures and untranslated measures under `limitations.multi_fact_views.views`.

**Verified.**

- Offline: `tests/unit/services/tools/metric_view_utils/test_multi_fact_views.py` runs a made-up two-fact model with option on. The model has a shared calendar and company, a dimension only one fact has, a sum, a ratio, a distinct count, a selection over both facts, and a fact with no shared dimension. The test executes the view on SQLite and compares each measure with a value computed by hand.
- Offline: `test_multi_fact_dimensions.py` runs a made-up model with three facts, a calendar with measures of its own and wrappers homed on the calendar: a sum over three facts, a `SWITCH` over three facts' measures with a selector parameter, prior-year branches (`[Sales PY] - [Refunds PY]` and a selector over them), a ratio to `MAX(Calendar[month])`, and wrappers over two facts that read a disconnected daily calendar (checked on SQLite against DAX's grand totals). All of them translate on one combined view, the calendar keeps its view, and a fact that shares nothing is still refused. Not yet run on a SQL warehouse.
- Benchmark, `synthetic_retail` with the option on: `Return Rate` and `Net Sales After Returns` newly translate, 22 → 24 business measures. Both have the stated difference "by channel the part of Returns is blank".
- Live on 2026-12-10, `synthetic_retail` in a scratch schema on a SQL warehouse:
  - `Return Rate` by year and region and `Net Sales After Returns` by month equal hand-written SQL on the same rows;
  - the copies of `units_sold`, `returned_units` and `sales_amount` equal the facts' own views by category;
  - a tagged `COUNT(*)` and `COUNT(DISTINCT …)` are exact;
  - `returned_units` by channel is blank per channel, with the total on the row of no channel.

**Why this design** (checked against the public metric view docs: joins, composability, YAML syntax, materialization):

- A view has one `source`, which may be a SQL query. Its joins are `LEFT OUTER` and must be many-to-one ("if the join produces a fan-out, measures return incorrect results"). Joining two facts is therefore never correct; adding their rows is.
- `MEASURE()` composes measures "defined earlier in the same metric view", hence the copies come first.
- Aggregate `FILTER (WHERE …)` clauses are documented measures.
- Rejected:
  - Pre-aggregating each fact to the shared grain and joining the aggregates (`FULL OUTER`) is exact only at that grain or coarser and wrong for distinct counts.
  - A `one_to_many` join of each fact from a spine of the shared keys (available on the warehouse used above; the docs require DBR 18.1 and YAML 1.1) aggregates each fact separately. But the spine must itself be a union of the facts' keys, "a single aggregation function must reference columns from only one source", so a base measure's `FILTER` on a dimension column does not carry over, and no column of a one-to-many join can be a field. A fact's own dimensions, such as `channel`, would be lost, with no gain in exactness for the queries both accept.
- Materialization: these views have no parameters unless a selection measure adds one, and a measure with several aggregates or a `MEASURE()` composition matches exactly only (no rollup), as on any view.

Limits:

- A measure over facts that share no dimension has no view (by design).
- The copies of the facts' measures are placements too: on the combined view they carry the stated difference of the dimensions that do not reach their fact.
- Not compared with Power BI by the reconciliation loop yet.
- A fact's view filter (`filter:`) that reads a joined table cannot be applied in a union arm: that group gets no view, and its measures keep their reasons (logged).

---

### Ranks over a dimension (`static_ranks`)

A metric view ranks the rows of a query, not the members of a dimension, so `RANKX(ALL('Product'[Product]), [Net Sales])` has no view form and is a gap by default. With `static_ranks` true, the rank is computed in the view's source, over all the data:

- the source becomes a query that passes the fact's columns through and joins one rank attribute per (dimension, ranked measure, order, tie rule). Each member of the dimension (every row of its table, or each distinct value of the column) gets the rank of its ranked measure, `RANK()` for `Skip` (the DAX default) or `DENSE_RANK()` for `Dense`. A member with no rows ranks after the others.
- the rank measure is `MIN(source.<attribute>)`, exact at the member's grain: group by the member dimension the view exposes next to it.
- a measure that keeps its value where the rank holds (`IF([Rank] < 4, [M], 0)`, `CALCULATE([M], FILTER(...))`, `SUMX(FILTER(VALUES(...)), [M])`) becomes its aggregate with the rank condition in each `FILTER`. `[M] - [Top N]` is arithmetic over translated measures and needs nothing more.

Stated difference: the rank does not react to the query's filters. It equals the Power BI rank only when no other filter is active, and a date filter gives a different top three (checked live on a synthetic model: the static top three of January was 800, the dynamic one 700; February matched). Each such measure says so in its comment and in the record (`stated_difference`). A `SWITCH(TRUE(), ISINSCOPE(...), RANKX(...))` uses the finest branch; Power BI ranks the other levels at the other visual levels, and the view does not. `ALLSELECTED` has no static form. The migration report's section "Ranks computed in the source" lists each attribute and the measures that read it.

---

### Dimension tables of a view (`dimension_tables.py`)

A view joins the dimension tables its fact has a relationship to. Three rules apply once the joins are final:

- **The table's columns are dimensions.** Every visible column of a joined dimension table becomes a dimension `<alias>.<column>`, named `to_snake_case(column)` and commented `<Column> from <Table>`; when the view already has that name (a fact column, another table, a measure) it is `<table>_<column>` (`dim_customer_region`), which the dashboard creator also resolves for `Dim_Customer[region]`. The columns are the source view's real columns (read mode), else the columns the table's query selects as they are: a column the query renames or computes is not a column of the physical table the join reads, so it is left out. Hidden columns are left out when the config says which (`dimension_exclusions[<table>]`, which config-gen fills from Power BI `isHidden`); without that every column is taken. The table's join key is left out (the next rule exposes it). A table whose `join_key_map` entry lists `dim_columns` keeps exactly those. At most `max_dimension_table_columns` columns per table (pipeline config, default `30`; `0` adds none); a table cut to the cap is named in the view's comment and under `limitations.dimension_tables`. These dimensions never become a prior-year period key: the windows a view gets do not change with them.
- **A join's key is read through the join.** A dimension that is the fact's foreign key of a plain join (`source.comp_code`, from the fact's GROUP BY or the join-key rule) reads the dimension table's key instead (`dim_company.comp_code`), as Power BI groups `Dim_Company[comp_code]`: a fact row with no dimension row falls in the empty group, and the value is the dimension's (`0572`). Only when the table is known to have the key column; kept on the fact when `dimension_exclusions` says the dimension's key is hidden and the fact's is not.
- **A measure reads the table its DAX names** (`measure_column_binding.py`, on the measures as the YAML is written). In a metric view a bare name in a measure resolves to the view's dimension of that name before the source's column (checked on a warehouse on 2026-12-10). With the key read through the join, `FILTER (WHERE region IN ('X','Y'))` read `dim_regions.region` and dropped the fact rows whose code the dimension table lacks (a run on a real model: 4 measures off by -30 % and -95 %, no warning). So a bare name a dimension shadows becomes `source.<col>` when the DAX filters the fact's column (`Sales[region]`); a reference whose DAX names the column only on joined dimension tables under one alias (`Regions[region]`, `Regions[region_name]`) reads that join (`regions.region`), whether it was written bare or `source.<col>`: Power BI filters the dimension's column. A name no dimension shadows is left bare (it resolves to the source). The dimension names are not changed: a dashboard and a mapping find the key by its name. A column a source query adds (a folded calendar) stays on the source.
- **Join keys of different types.** When the column types are known and a plain join compares a number with a text, the text side is cast to the number's type: `source.comp_code = TRY_CAST(dim_company.comp_code AS INT)`. A zero-padded code (`0572`) then matches `572` without knowing the code's width, which the generator cannot know offline; a text key that is not a number matches no fact row. The view's comment says which join was cast and why. Types come from the source views' columns (`source_columns_json` with `type`, which the reconciliation loop reads at deploy in read mode, before the real generation) or from the pipeline config key `column_types` (`{"<table>": {"<column>": "<type>"}}`). Without either (a JSON-mode run on physical tables), a type mismatch cannot be seen and the join is written as it is: give `column_types`, or `join_key_map[<dim>].pad_key` (`{"len": 4}`, an `LPAD` of the fact key) when the width is known.

Stated difference: a metric view joins its dimension tables to the fact (its `source`) with a `LEFT OUTER JOIN`, and a join must be many-to-one ([Databricks: model metric views](https://docs.databricks.com/aws/en/metric-views/data-modeling/joins)). So a dimension member with no fact row is never a row of the view's answer, whichever column is grouped by. Power BI shows such a member when the measure is not blank there (`DIVIDE(a, b, 0)` shows 0). A view with such a measure says so in its comment, naming the measures. Grouping through the join does not change this; it fixes the group values and the empty group, not the missing members.

### A total over a table with no relationship

`DIVIDE([Net Revenue], SUM(Sales_Targets[target_revenue]))`, where `Sales_Targets` has no relationship path to the tables `[Net Revenue]` reads, divides by one number in every cell: no filter of the query reaches `Sales_Targets`, so the sum is that table's grand total (within its own Power Query). The generator translates such an aggregate as a constant column of the fact's source:

```yaml
source: |-
  SELECT _kt_src.*, (SELECT SUM(_kt_t.`target_revenue`) FROM (
  <the Power Query of Sales_Targets>
  ) _kt_t) AS _kasal_total_sales_targets_target_revenue_sum
  FROM (
  <the fact>
  ) _kt_src
measures:
  - name: revenue_vs_target_pct
    expr: MEASURE(net_revenue) / NULLIF(MAX(source._kasal_total_sales_targets_target_revenue_sum), 0)
```

The subquery is in the source, not in the measure: a measure is an aggregate over the source's rows, and `MAX` of a column that holds one value is that value in every group. Checked live on `example_sales`: the view deploys and the measure agrees with Power BI in 81 of 81 cells (total and by month). No query of the view differs, so the measure carries no stated difference.

It applies when the relationships describe the measure's other tables and none of them reaches the aggregated table over any relationship, active or not, in either direction. The aggregate is `SUM`, `AVERAGE`, `MIN`, `MAX`, `COUNT`, `COUNTA`, `COUNTROWS` (blank when the table is empty) or `DISTINCTCOUNT` (which counts a blank as one value, as DAX does) of one column of that table, written in the measure or as a measure of its own (`[Total Target]`). When a relationship path exists, the total depends on the query's filters and the measure stays a cross-fact gap; so does a measure that reads the table in any other way. A relationship to an automatic `LocalDateTable_*` does not count as a path.

**Filtered totals** (`disconnected_filters.py`). An aggregate that `CALCULATE` filters on the unrelated table's own columns only is still one number in every cell. The query's filters never reach the table; the `CALCULATE` filter only restricts that table's rows. So the total is a scalar subquery with that `WHERE`, on single-fact and combined views and in read mode. The filters it reads are `T[c] = literal`, `<>`, `IN {…}`, `<`, `<=`, `>` and `>=` with a number, `&&`, `||`, `AND`, `OR`, `KEEPFILTERS`, and `FILTER(T, …)` / `FILTER(ALL(T), …)`. Comparisons follow DAX: text compares with text without regard to case and with no implicit cast, a number compares with a number (`TRY_CAST`), BLANK equals `""` and `0` (a NULL row passes `= ""` and `<> "x"`), and no condition is NULL. A filter that reads another table, a measure, a function (`TODAY()`, `SELECTEDVALUE`, `ISFILTERED`) or a variable is refused. The measure stays as it is, and the reason is listed under `limitations.disconnected_totals_refused` and in its untranslated reason. Off with `disconnected_totals: false` in the pipeline config. In read mode the fact is its source view and the total reads the unrelated table's source view, `(SELECT SUM(_kt_t.<col>) FROM (SELECT * FROM <its source view>) _kt_t)`; a table with no usable source view keeps its query (see "Read mode and a source query" below). Each total is listed under `limitations.disconnected_totals`.

### Calendar rows (`calendar_rows`)

Power BI evaluates a measure for every member of the calendar a query groups by, rows or none. In the months after the last order a year-to-date total carries on, a prior-year value shows the year before, and `1 - DIVIDE([Net Revenue], [Gross Revenue])` is 1. A metric view has a group only where its source has a row, so by default it returns nothing there (12 cells of `example_sales` on 2026-12-09). The Databricks page on window measures recommends the same remedy: densify the source to a complete set of periods.

With `calendar_rows: calendar`, a view whose window measures order by a dimension of one calendar join (`source.<date> = <calendar>.<key>`) gets as its source:

```sql
SELECT _cr_f.*, COALESCE(_cr_f.order_date, _cr_c._cr_key) AS _kasal_calendar_key
FROM (SELECT _cr_b.*, 1 AS _kasal_fact_row FROM (<the fact>) _cr_b) _cr_f
FULL OUTER JOIN (SELECT DISTINCT _cr_cs.date AS _cr_key FROM <calendar> _cr_cs) _cr_c
  ON _cr_f.order_date = _cr_c._cr_key
```

- each fact row is there once and unchanged, and each calendar key with no fact row is one row whose fact columns are `NULL`; the calendar join reads `source._kasal_calendar_key`;
- every aggregate of every measure is limited to the fact rows (`FILTER (WHERE _kasal_fact_row = 1)`, added to a `FILTER` the measure has), so a base measure is what it was wherever the view had rows and blank on the calendar's own rows. A count over no rows is blank in DAX, not 0: `NULLIF(COUNT(...), 0)`. A total over a table with no relationship (above) is on those rows too;
- the windows the view already has then read the calendar's months: a to-date total carries on, a prior-year value shows the year before;
- a sum or difference with a quotient term counts a blank quotient as 0, as DAX does: `1 - DIVIDE(a, b)` becomes `(1 - COALESCE(a / NULLIF(b, 0), 0))`.

Why not shifted copies of the fact (the fact rows again, 12 months later, read by the prior-year measure): they give a row only where the year before had one, so a month whose previous year was empty still has no to-date value; they double the rows every other measure must then filter out; and they replace the view's windows with a second way of shifting. Import BI's view of `example_sales` does that and counts orders as 0 in the shifted months, where Power BI is blank (4 cells). The calendar rows are the periods Power BI evaluates.

Checked live on `example_sales` (2026-12-10, same rows as the Power BI model): with the option, 727 of 727 cells agree with Power BI (the eight measures compared before: 646 of 646, was 634 of 646; `Revenue vs Target %`: 81 of 81). Without it, 715 of 727, the same 634 of 646 as before. Each period the calendar table has gets a row, so a calendar that runs years past the data gives those years too, as Power BI does.

**Grouped by a dimension that is not the calendar's** (a customer's nation, a market segment, a fact column), the calendar's rows have `NULL` in every fact column, so `NULL` in every joined dimension: they form one extra group with an empty member. Power BI has no such member. On `example_sales` (2026-12-10, live) every measure is blank in that group except `Discount %`, which is 1 there (`1 - DIVIDE` over no rows). Making that measure blank too would not help: a group exists wherever the source has a row, whatever its measures return, so the empty row would stay with all its cells blank. A view-level `filter` cannot remove the rows either, as it would take them from the calendar queries too, and a join cannot put a row in no group. So the view states it, and gives the means to leave the group out:

- the view gets the dimension `kasal_fact_row` (`COALESCE(source._kasal_fact_row, 0)`: 1 on the fact's rows, 0 on the calendar's own), named under `limitations.calendar_rows[].fact_row_dimension`;
- a query grouped by such a dimension adds `WHERE kasal_fact_row = 1`. That removes exactly the calendar's rows; they all fall in the empty group, so no other group and no value changes, and a fact row whose key has no match stays (Power BI's blank member). Checked live on `example_sales`: by nation 26 groups without the condition and 25 with it, by market segment 6 and 5, by customer 201 and 200, and none of the other cells changes. With the dimension added, the Power BI comparison is still 727 of 727;
- a query grouped by the calendar alone, or by nothing, leaves the condition out: that is where the calendar's rows give the months Power BI shows;
- the dashboard creator (tool 95) adds the condition to each widget grouped by a dimension that does not read only the calendar join; see "Views built with calendar rows" in [the Dashboard Creator page](tool-95-dashboard-creator.md).

**Prior-year and previous-period windows.** A window with an `offset` and `semiadditive: last`, queried without its order dimension (by company, or the grand total), is read at the last period of the group. The calendar's rows move that period to the calendar's end, in the empty group (which they share with the fact rows whose key has no match) and at the grand total, so until this change such a measure could show the year before the calendar's end there, where the view without calendar rows (and Power BI) is blank: on a customer model, 11 prior-year measures showed a value for the empty company member. Each such measure `m` now reads one of two helpers (`metric_view_utils/calendar_row_offsets.py`): `m_calendar_rows`, the window as it was, and `m_fact_rows`, the same window ordered by `kasal_fact_<order>` (the order dimension on the fact's rows, `NULL` on the calendar's own). `m` is `CASE WHEN MIN(<order>) = MAX(<order>) THEN MEASURE(m_calendar_rows) ELSE MEASURE(m_fact_rows) END`: a query at one period reads the calendar's window (the months without facts included), any other query the fact's, and gets the value of the view without calendar rows. The helpers are `helper_of` the measure and are not compared on their own; the measure keeps its stated difference, and `limitations.calendar_rows[].offset_windows_on_fact_rows` names them. Checked live on a made-up model (fact with a company, a company with no prior-year rows, rows with a company that has no match): by company and at the grand total the same values as without calendar rows, by month the prior year of the months without facts. `example_sales` with the option: 727 of 727 against Power BI.

Each measure whose value over no rows is not blank (such as `1 - DIVIDE`, or a `DIVIDE` with an alternate result of 0; found by evaluating the measure with every aggregate blank) carries the stated difference for the queries that do not filter: grouped by a dimension that is not the calendar's, the empty member shows that value. Power BI shows it for no such member, and for each member without rows of a dimension that has them (a nation with no order); a metric view has no row for those.

The view is left as it is, with the reason under `limitations.calendar_rows`, when no window orders by a calendar join (a view with no window, or a window on a period key of the fact), when the windows order by two joins, when the calendar join is not one equality, when a measure has a SQL window function. `off` (the default) changes nothing.

A fact whose columns are not known (no native query select list, no source columns) is not checked column by column, with the option or without: the dimension `kasal_fact_row` reads only a column the source query adds, and no longer starts that check (before 2026-12-10 it did, and every measure of such a view was dropped as "not written"; `sales_returns_sample` with the option lost its `Sales` view that way).

#### Read mode and a source query

In read mode (`read_from_source_layer`) the metric view reads the fact's source view, and the binding clears the view's SQL and filter, which the source view already folds in. The calendar rows and the totals above give the view a source query around the fact; that query is kept, over the source views (`metric_view_utils/source_template.py`). Each pass builds its query twice with one function: as before (outside read mode, byte for byte), and as a template in which the fact, the calendar join's table and an unrelated table are placeholders. The binding fills them in:

- the fact: `SELECT * FROM <the fact's source view>`;
- the calendar keys: the source view the calendar join reads (`SELECT DISTINCT _cr_cs.<key> ... FROM <catalog>.<schema>.src_<calendar> _cr_cs`), so a calendar whose Power Query keeps some periods gives those periods only;
- an unrelated table's total: `SELECT * FROM <its source view>`, or its query when it has no usable source view;
- a fact without a usable source view keeps the query outside read mode (raw tables).

A source-layer column whose name is not a plain identifier (`Plant Name`, `KBI (Value)`, an unaliased `sum(...)` in a native query) is created under its physical name (`plant_name`, `kbi_value`, `sum_...`, suffixed on a collision), because a materialized view refuses those characters even back-quoted. The DDL, the probed columns and the metric view's references take that name from one map (`source_columns.column_renames`), so they agree.

The query is in the metric view, not in the source layer: each source view stays the translation of one Power Query, the same for every metric view, join and consumer that reads it, and the deploy and heal loop sees a metric view over a query, as outside read mode. With the source views' real columns known (`source_columns_json`), the columns the query adds (`_kasal_fact_row`, `_kasal_calendar_key`, `_kasal_total_*`) count as the fact's, so no join, dimension or measure that reads them is removed as a source-column gap. Before 2026-12-10 both passes were off in read mode ("read mode: the source layer replaces the source query"; the totals left their measure a cross-fact gap). On the benchmark models in read mode, `example_sales` now has `Revenue vs Target %` (10 measures, was 9) and its calendar rows, and `sales_returns_sample` its calendar rows; the selection measures, the dimension tables and every other view are the same in both modes. Not yet deployed on a warehouse in read mode.

### Approximations (`approximations`)

A translated measure is one of three kinds, and every count keeps them apart (`approximations.py`):

| Kind | What it means | Where it is said |
|---|---|---|
| exact | the view's value is Power BI's | nothing to say |
| stated difference | Power BI's value under a condition the measure names (a grain, a fixed what-if value, the grand total of a switch) | `stated_difference`; see the sections above |
| approximation | the closest form a metric view can hold; the value can differ from Power BI's, and the text says how | `approximation` |

Like the product's Import BI, a measure that has no exact form is not left out: with `approximations: label` (the default) its closest form is placed in the view, labelled. Every approximated measure carries:

- in its comment, early so that the 4000-character limit never cuts it: `APPROXIMATION: <what differs>`;
- in the generator answer, `limitations.approximations`: `count`, `by_source` (`rule`, `llm`, `inherited`, `source`, `cross_fact`) and one entry per measure (`table`, `measure`, `original_name`, `source`, `approximation`); and the field `approximation` on its row of `resolved_measures_by_table` and of the specs;
- in the migration report, the section "Approximated Measures" (count and one line per measure);
- in `review.csv` (the reconciliation's review list), a column `approximation` with the label of each approximated measure, and `approximated` in the per-view overview (the count of in-scope measures in a view that are approximations);
- in the benchmark record, its own count `translated_approximated` (and `business_translated_approximated`, `approximated_at_or_above_bar`), never inside exact and never inside stated difference (see [the benchmark](./benchmark.md));
- in a headless run's summary, the column `Approximated` (`measures_approximated`, read from `limitations.approximations.count`);
- after the reconciliation loop, `approximations_reconciled`: each approximated measure with its `pct_aligned`, and how many reached the 90 % bar, apart from the rest. That is the check of which approximations actually match.

**Safety.** An approximation is written only for a measure with no exact or stated-difference translation: it never replaces one (the benchmark gate fails a measure that moves from exact to approximated, rule `exact_became_approximated`). A measure that reads an approximated one (`[Name]` in its DAX, at any depth, in any view) carries the label too, as `through [Name]: <its text>`. `approximations: off` writes nothing of this: the views, the answer and the report are those of a run before the option existed (checked on the four benchmark models: identical YAML and answer, apart from the report's timestamp).

**Where approximations come from.**

- *The rules.* `CALCULATE([M], ALLSELECTED(T[c]))` is read as `ALL(T[c])`: the `range: all` window is placed over every dimension that reads `T[c]`, a derived one (the month of a date) included. Text: `ALLSELECTED('Calendar'[Date]) read as ALL('Calendar'[Date]); the value ignores the query's grouping and filter on Date_month. Equal to Power BI where nothing outside the visual (a slicer, a page or report filter) filters 'Calendar'[Date]; with such a filter Power BI keeps the selection and this view does not`. An `ALLSELECTED()` with no argument stays refused.
- *The LLM fallback* (with `use_llm_fallback`). After the exact round, a measure the model declined for having no exact form gets one approximation round (`dax_llm_approximation.py`): the same batch prompt, each measure's earlier reason, and a directive that asks for the closest SQL and REQUIRES a one-line `approximation` saying what differs. Offered: a decline (`LLM declined ...`) that is not `display_layer` (the model's `out_of_scope` is a number that reads outside the view: it is offered, and the guards refuse an answer that reads what the view does not have); an exact answer a guard rejected (`LLM translation rejected: ...`), offered with that reason so the answer can keep the guard, which still judges it; and a switch on `ISFILTERED` / `HASONEVALUE` / `ISINSCOPE` that the selection rules could not read (tests combined with `&&` / `||`, or inside an expression), which the exact round never asks about. Each measure is offered once. The answer passes every guard an exact answer passes (`_apply_parsed`): DAX left in the SQL, a column or name the view does not have, a folded what-if value, a number for a DAX that is not one, a referenced measure's filter dropped, DIVIDE's alternate dropped, an aggregate inside an aggregate. Two differences, both for the approximation only: the row-iterator check (`SUMX` over a bare `[M]`, which no aggregate reproduces exactly) is lifted, because the statement says the iterator is read at the query's grain; and an answer whose DAX reads another fact of the model (a table with its own source that is neither this fact nor a join) is refused unless its statement names that fact (`the DAX reads <fact>, another fact: ... the answer does not say that the part from it is not included`): the view has none of its rows, so the closest form leaves that part out, and it may do so only by saying so. Nor is a measure offered whose DAX reads a measure with no translation (`dax_llm_approximation.reads_untranslated`): on `sales_returns_sample` the model answered `WIF Adjusted Net Sales` with the what-if value `[% Return Rate Value]` read as 0, a folded value and not an approximation. The time-intelligence gate applies as in the exact round.

  **Dependencies first** (`approximation_rounds`, up to three passes). A measure that waits for an untranslated one is not offered in a pass; once that one is placed, its declined readers get one more exact offer (and their readers after them), and a reader still declined is offered to the next pass. A reader translated so inherits the label. A switch on the query's filters whose grand-total branch reads a measure the rules cannot rebuild from its DAX reads the view's LLM translation of it instead (`slicer_branch.llm_refs`), so it is placed by the selection rules' grand-total route with its stated difference, and the label of what it reads.

  **Scope** (`approximation_scope`, tool option and pipeline config key): `all` (the default) offers every measure of the view still without a translation, also a rule refusal the exact round never sees (an `ISFILTERED` switch with `selection_measures: off`, an `ISBLANK` guard), apart from text and formatting, a slicer or what-if value (`SELECTEDVALUE`, a slicer parameter: an approximation would fold it), an `EXTERNALMEASURE` and a rank (`RANKX`, `RANK() OVER`): a rank is never offered to the approximation round in either scope (`dax_llm_approximation.eligible`, since ebb934c1d), because the answer would be the ranked value, not a rank. A rank goes to `static_ranks` instead. `refused` offers only what is listed above. The guards are the same for both; any other value is refused before generation.

  **A measure over several facts** (`approximation_homes.py`). With `approximation_scope: all`, the LLM fallback on and `multi_fact_views` off, a measure whose columns are in more than one fact, homed on a table with no view, is homed on its main fact (the fact with a view its DAX reads most often; ties: the first the allocator lists), and the run lists it in `limitations.approximation_homes`. There an exact LLM answer is refused (it could only leave the other facts' part out without saying so), and an approximation is placed only when its statement names each fact it leaves out ("the part from `<fact>` is not included"). With `multi_fact_views: conformed` the measure is left to the combined view, as before; a measure the combined view refuses is placed by the next rule (below), not here.

  **A measure over several facts that no combined view holds** (`cross_fact_parts.py`, `by_source` `cross_fact`). A measure is in no view when no view reads all its facts: with `multi_fact_views: conformed` the combined view refused it (the facts share no conformed dimension as a group, or the group placed nothing), and with `multi_fact_views: off` no combined view is built. With `approximations: label` and `approximation_scope: all` every such measure that reads two facts (in its own DAX, or through the measures it references) is a candidate, whatever the option. It is placed on its main fact when each other fact shares a key with the main fact: a direct join of both to one dimension on the same column (`multi_fact_builder._identity`). The rule needs no LLM.
  - The main fact. A measure the planner homed on one of its facts keeps that home, and its main is the fact its DAX reads most often, as before. A measure homed on no table takes the fact it reads most, counting its own references and those of the measures it references (each measure once); a tie goes to the fact sharing keys with most of the other facts it reads; then to the name (alphabetical).
  - A measure takes at most 16 other facts (`MAX_PARTS`): one LEFT JOIN of a pre-aggregated subquery each. A measure with more is refused with the count in its reason.
  - The other fact's part is its columns summed by those keys. It is pre-aggregated to one row per key and LEFT JOINed to the main fact's source, so the main fact's rows never fan out. The part is written on the first row of each key only (`CASE WHEN ROW_NUMBER() OVER (PARTITION BY <keys>) = 1 THEN part END`), so a `SUM` over the view's rows adds each key's part once. The measure reads that column in place of `SUM(<other fact>[column])`.
  - The translation is the translator's, or, for a sum or difference of terms it translates one by one (`SUM(a[x]) - SUM(b[y])`), their SQL joined the way DAX adds (a BLANK counts as 0: `blank_as_zero_sums`) and accepted by the arithmetic guard (`rejection_reason`).
  - A DAX the rewrite cannot express is refused and the measure stays in no view, with the reason added to its own: an aggregate other than `SUM` of the other fact (`AVERAGE`, `COUNTROWS`), a filter on it, a measure of it that reads it another way (an iterator such as `SUMX` or `FILTER` over the fact, or a `MAX`/`MIN`, is not a plain `SUM` of one column), a fact with no direct shared key with the main fact, more than 16 other facts. A selection measure (a `SWITCH` over a slicer that picks between measures) stays refused unless every branch is placeable; the pass does not place a selector it is unsure of.
  - The label says what differs, and is generated per measure. Example: `the part from Shipments is joined on store_id, the part from Stock is joined on product_id, once per key of Orders: equal to Power BI at the grand total; in another grouping only the sum over the groups is Power BI's; keys that Orders does not have are not included, and a filter on another column of Orders that removes a key's first row removes that key's part`. When every part has the same keys, the label also says "at the grand total and a query grouped by <keys> alone".
  - Why the groups are only the total: a row-level source cannot know the query's grouping. A key's part sits on that key's first row, so a query grouped by exactly the key (or the grand total) gets each key's part in its group. A query grouped by any other columns gets, in each group, the parts of the keys whose first row it holds, so the total over the groups is Power BI's and a group is not. A filter on another column can remove a key's first row, and with it the part.
  - Made-up example (the benchmark model `multi_fact_triangle`: Orders on store and product, Shipments on store and calendar, Stock on product and calendar; no dimension shared by all three). `Stock Balance Gap = SUM(Orders[qty]) - SUM(Shipments[shipped_qty]) + SUM(Stock[on_hand])` is placed on Orders. Its source gets `_kasal_part_shipments_shipped_qty` (the shipments per store) and `_kasal_part_stock_on_hand` (the stock per product), each a LEFT JOIN to a per-key subquery, and its measure is `CASE WHEN COALESCE((SUM(source.qty)), (SUM(source._kasal_part_shipments_shipped_qty)), (SUM(source._kasal_part_stock_on_hand))) IS NOT NULL THEN (COALESCE((SUM(source.qty)), 0) - COALESCE((SUM(source._kasal_part_shipments_shipped_qty)), 0) + COALESCE((SUM(source._kasal_part_stock_on_hand)), 0)) END`.
  - `approximations: off`, or `approximation_scope: refused`, places nothing: the measure stays in no view with its combined-view reason.
  A selection measure homed this way (`slicer_homed.py`) is translated by the selection route on its main fact too: the CASE over the parameter keeps the main fact's branches, a branch that reads a fact it was homed away from is `NULL`, and the measure is a rule approximation naming the facts left out ("the part from `<fact>` is not included: the selection 'B' reads it and is NULL in this view"). When the dropped branch is the measure's essence (the one the parameter's default selects, or every branch) no CASE is built; the measure keeps only a translation from the LLM approximation round whose approximation names each other fact. A selection measure that was not homed is still declined when a branch reads another fact ("a view reads one fact").

  **The outcome stays in the reason**, after the earlier one: `; approximation declined: <the model's second answer>`, `; approximation refused: <guard>` (also for an answer without the statement), or `; not approximated: reads [<name>], which has no translation in this view` for a measure that was never offered.

- *A source read past a row limit* (`source_approximation.py`, `by_source` `source`). A development copy of a model often caps each source query with a parameter: `#"Kept First Rows" = Table.FirstN(Source, RowLimit), Result = if RowLimit > 0 then #"Kept First Rows" else Source`. When that parameter has a value, Power BI itself holds only the first N rows of each query. The Table.Combine reader (see "A table that combines other queries of the model") reads such a member with ALL its rows, what the model reads with the parameter unset, and the `mquery_json` entry carries the limits (`row_limits`), the label and the exact reason. The first N rows are never reproduced in SQL: M's row order is not defined for a SQL source, so no `LIMIT` names the rows Power BI kept. The generator decides per table, in this order: (1) the limit does not bind: every limited member returns at most N rows (pipeline config `source_row_counts: {member query: rows}`, counted on the warehouse), so `Table.FirstN` keeps every row and the source is exact; (2) a declared value: pipeline config `m_parameter_values: {RowLimit: null}` (null or a value that is not positive) takes the `else` branch, which is the read, so the measures are exact for that value and state the difference ("equal to Power BI where RowLimit is not set, the value declared in m_parameter_values; this copy of the model has RowLimit = 1000 and keeps only the first rows"); a declared positive value is checked against the counts like the model's own; (3) otherwise every measure on the table, every measure whose DAX reads a column of it, and (through the propagation) every measure that reads those, carries `the model limits each source query to the first 1000 rows (RowLimit = 1000); the view reads all rows; equal to Power BI only where RowLimit is not set`. With `approximations: off`, case (3) leaves the table without a source and every measure on it is refused with the exact reason (`... step 'Kept First Rows' (Table.FirstN) keeps only the rows that come first (RowLimit = 1000)`), as before. Nothing counts the rows on the warehouse yet: `source_row_counts` is supplied by whoever runs the generator.
- *A model's exact answer with `ALLSELECTED`.* Its removed targets are read from the DAX as for a rule (`whole_dax_removal(..., allselected_as_all=True)`), so an answer `MEASURE(units_returned)` to `CALCULATE([Units Returned], ALLSELECTED('Calendar'[Date]))` gets the same window and the same label instead of the removal guard's refusal. (The per-measure fallback the batch path uses for an unparseable answer keeps the refusal.)

**Not approximated (and why).** These stay gaps with their reasons:

| Refusal | Why no approximation |
|---|---|
| `RANKX` over a dimension | the closest form is `static_ranks` (a stated difference, an option of its own); a rank of the query's rows is a different number |
| `RANKX(ALLSELECTED(...))` with `static_ranks` | no source form keeps the visual's selection; a rank over all data is the `ALL` case, already a stated difference |
| `ALLSELECTED` in a share of total or a ratio under removal | the helper shapes are exact constructions; reading them as `ALL` is left to the LLM round |
| `ALL` / `REMOVEFILTERS` over a derived dimension, a non-month level, a non-aggregate | an exact refusal (the window cannot be placed), not an inexact shape |
| `TODAY()`-relative logic, `OR` / `AND` of `ISFILTERED` tests, calculation-group items (`SELECTEDMEASURE()`) | no rule reads them; the LLM round may approximate them (the decline or the selection refusal is offered) |
| display text (`FORMAT`, colours, labels), a `SELECTEDVALUE` of a what-if with no value, another fact's part left out without naming it, unknown columns | not a number a view can hold, or the result would be silently wrong |

**Default `label`, and why.** The aim is coverage like Import BI: a migrated report should show a value for as many measures as the view can hold, not a blank. That is safe only because nothing counts an approximation as exact: the comment, the answer, the report, the record and the run summary each say it apart, the gate fails an exact measure that becomes one, and the reconciliation shows which of them agree with Power BI. Set `approximations: off` for a migration that must hold exact or stated-difference measures only. Also a pipeline config key; any other value is refused before generation.

### The LLM fallback's exact round: families, answer checks, routed declines

With `use_llm_fallback`, the measures of a view that no rule translated go to the model in one call per *family* (`dax_llm_families.py`, run by `dax_llm_batch_round.py`):

- **Dependency-first.** A measure's level is 0 when it reads no other measure still to be translated in this view, else one more than the deepest one it reads. Levels go in order, so a measure is sent after every measure it reads has an answer, and its prompt lists their `MEASURE()` names. The list is chosen for the family: the measures it reads come first and are never cut, then the measures those read, then others up to 50 (before, it was the first 50 names in alphabetical order). The measures it reads that have no translation are named as such, and a measure that needs one is declined with `needs missing_measure`.
- **By what it reads.** Within a level: measures that read no fact first (constants, parameters, a calendar), then this view's fact only, then those that also read another fact.
- **Split at shared base measures.** Measures reading the same base measures are one family; a base read by more measures than one call holds does not join them.
- **Capped.** At most `dax_llm_batch_size` measures (Tools, Advanced; default 12) and 12,000 characters of DAX per call. The DAX function reference is chosen per call from the functions its measures use (`function_ref_retriever.py`), as before.

Every answer passes the guards of `_apply_parsed`, then two more checks. A refused answer is undone and the measure is asked once more **alone**, with the reason (and the failing case) in its prompt. A second refusal leaves it a gap: `LLM translation rejected: <reason> (after one retry)`.

1. **No filter borrowed from a neighbour** (`llm_batch_filter_check.py`). A string literal of the SQL, or a column it reads, that only another measure of the same call reads is refused. What justifies a literal or a column: the measure's own DAX, the DAX of the measures it reads (followed a few levels deep), and the rules' SQL of those. This is the case from a large customer model, `CALCULATE(SUMX(f, f[q]))` answered with the work-centre and country filters of its neighbour; the batch prompt now also says that each measure is translated from its own DAX only. The same check applies to an approximation answer in the approximation round.
2. **Shape test** (`dax_llm_shape_tests.py`, with the DAX evaluator `dax_shape_eval.py`). It builds a 12-row table from the columns the DAX and the SQL read, in three groups by a column neither reads:
   - text columns hold the literals both compare with, two other values and a BLANK;
   - number columns hold numbers and a BLANK. A number column compared with a number holds the values around the literal and no BLANK.

   The DAX is computed on the table exactly. The SQL runs on SQLite as the view will hold it (after `sanitize_measure_sql`), at the grand total and per group. The two must agree. Caught: a filter the DAX does not have (or one it dropped), `<>` that drops the BLANK rows, a BLANK operand of `+` that blanks the sum, a CALCULATE filter read as an intersection where it replaces the outer one (`CALCULATE([EU Amount], Region = "US")` is the EU amount), `DISTINCTCOUNT` that does not count the BLANK, a wrong ratio.

**Declines name their requirement** (`dax_llm_decline_routes.py`). The output contract asks a decline for `"needs": {"kind", "on"}`, and the reason carries it (`LLM declined [...] — needs filter-context removal on Geo[Country]; ...`). Where Kasal has a route, the measure is offered once more with the route's building block in its prompt:

| Need | Route | Retried when |
|---|---|---|
| `filter_removal` | the range-all window the pipeline places | always |
| `selection_test`, `parameter` | a parameter of the view on that column | a parameter matches |
| `time_intelligence` | a window over the period column | the reconciliation validates the run |
| `missing_measure` | `MEASURE()` of it | it is translated by then |
| `disconnected_table` | the `_kasal_total_...` column of the source | the column exists |
| `second_fact` | none here (a combined view, or the approximation round) | never |

A measure still declined after its route says so: `...; <kind> route tried once`.

**Limitations of the shape test.** It is skipped, so the answer is judged by the other guards only, when it cannot be computed exactly:

- the DAX reads another table, removes filters (`ALL`, `REMOVEFILTERS`), shifts time, reads a selection, uses `VAR`, is text, or divides by zero with `/`;
- the SQL has a window or a join, or uses a function SQLite does not have;
- the measure is placed with a window.

A BLANK against 0 is not judged: a group with rows but no match counts 0 in SQL where DAX gives BLANK. The table is small and fixed, so a wrong answer that agrees on these rows passes. The DAX is computed with `CALCULATE` filter replacement, but not with replacement over a table filter.

### Review drafts (`review_drafts.py`)

When a guard refuses an LLM answer that proposed SQL, the proposal is kept as a **review draft** on the measure, so a reviewer does not write it from scratch. The guards that refuse are the ones above: the sanitizer and answer checks of `_apply_parsed`, the borrowed-filter check, the shape test, and the approximation round's text rule. The draft holds three things:

- the proposed SQL (redacted with the backend's secret detector, and capped at 2,000 characters, ending in `…` when cut);
- the model's own `approximation` or `explanation` line, when it gave one;
- the guard's objection, the reason the answer was refused.

A plain decline has no draft: the model offered no SQL. A draft that a later answer places as a translation is discarded.

**A draft is not a translation, and is never deployed.** It does not set `is_translatable`, it is not emitted as a measure, and it is not counted as translated, approximated or a stated difference, in the reports, the limitations, the benchmark or the reconciliation. The deployed measures are the same with and without drafts. A draft appears only in:

- the view's YAML, in the commented *Not emitted as measures* block under the measure's DAX: `Draft SQL (not deployed, needs review): <sql>` and `Not placed because: <objection>`;
- `review.csv`, columns `draft_sql` and `draft_objection`, on the `not_translated` row of the measure;
- `report.md`, section **Review drafts**, with the count and a pointer to `review.csv`;
- `limitations["review_drafts"]`: the count, and each measure with its objection.

**How a reviewer accepts one.** Read the objection first: it names what the guard found (DAX left in the SQL, an unknown column, a filter borrowed from another measure, a shape mismatch). If the proposed SQL is right, copy it into the view's measures in the YAML, deploy the view, and run the reconciliation against Power BI. Only the reconciliation says whether the copied measure matches the Power BI value. Until then the measure is still a gap, and the draft is never placed by Kasal.

## Configuration

| Parameter | Required | Default | Description |
|-----------|----------|---------|-------------|
| `measures_json` | JSON mode | - | Output from Tool 73 |
| `mquery_json` | JSON mode | - | Output from Tool 74 |
| `relationships_json` | No | - | Output from Tool 75 (improves join detection) |
| `what_if_values` | No | - | `{"Table" or "Table[column]": number}`, as a mapping (a nested mapping in `kasal.yml`) or as its JSON text: the value of a what-if parameter in the measures that read it (see "What-if parameters with a supplied value"). Anything else is refused with the reason; nothing is generated. |
| `what_if_mode` | No | `parameter` | `parameter` (a metric view parameter, interactive) or `constant` (the value fixed in the measures). See "What-if parameters". |
| `selection_measures` | No | `parameter` | `parameter`: a slicer reader, a measure picked by a slicer and a switch on `ISFILTERED` / `HASONEVALUE` / `ISINSCOPE` become metric view parameters (default "nothing selected" / the grand total), each with a stated difference; `off`: they stay gaps. Also a pipeline config key; when it is not set, the old key `slicer_parameters` (`true` / `false`) is read. Any other value is refused. See "Measures that read a slicer or parameter". |
| `static_ranks` | No | `false` | `true` computes a rank over a dimension (`RANKX(ALL(Dim), [Measure])`) in the view's source over all data, and the Top N / Other measures that read it. See "Ranks over a dimension". |
| `multi_fact_views` | No | `off` | `conformed` adds one view per group of facts that measures over several facts connect: a tagged `UNION ALL` of the facts' rows, each aggregate on its own fact's rows, each measure with a stated difference for the dimensions that do not reach its facts. Set it in `config_json` (pipeline config key); an unknown value is `off`. See "Measures over several facts". |
| `approximations` | No | `label` | `label`: a measure with no exact form is placed with its closest form, labelled `APPROXIMATION` and counted apart from exact and stated-difference measures; `off`: such measures stay gaps, and the output is that of a run before the option. Any other value is refused. See "Approximations". |
| `approximation_scope` | No | `all` | Which measures the LLM approximation round offers: `all` every measure still without a translation (not text, a slicer or what-if value, or an `EXTERNALMEASURE`), and a measure over several facts homed on its main fact when `multi_fact_views` is off; `refused` only the LLM's declines, guard rejections and the selection switches the rules could not read. The same guards for both. Any other value is refused. See "Approximations". |
| `calendar_rows` | No | `off` | `calendar` gives each view whose window measures order by the calendar a row for every calendar key without facts, as Power BI evaluates every calendar period. Any other value is refused. See "Calendar rows". |
| `config_json` | No | `{}` | Pipeline config (see [Config Guide](../UCMV_PIPELINE_CONFIG_GUIDE.md)). In a flow, the config handed off by Tool 90 fills an empty value. A value that holds switches only (for example `{"read_from_source_layer": true, "slicer_parameters": true}`) is kept on top of the handed-off config; a value that is a pipeline config of its own (`join_key_map`, `enrichment_joins`, `filter_sets` or `measure_resolutions`) is left as it is. |
| `catalog` | No | `main` | Target Unity Catalog name |
| `schema_name` | No | `default` | Target schema name |
| `workspace_id` | API mode | - | PBI Workspace GUID |
| `dataset_id` | API mode | - | PBI Dataset GUID |
| `tenant_id` | API mode | - | Azure AD tenant ID |
| `client_id` | API mode | - | SP client ID |
| `client_secret` | API mode | - | SP client secret |
| `use_llm_fallback` | No | `false` | Enable LLM for untranslatable DAX |
| `llm_workspace_url` | LLM | - | Databricks workspace URL |
| `llm_token` | LLM | - | Databricks PAT |
| `inner_dim_joins` | No | `false` | Use INNER JOIN for dimensions |
| `unflatten_tables` | No | `false` | Rebuild a flattened name (`main.test.prod__md__dim_company` -> `prod.md.dim_company`), but only when the rebuilt table is listed in the pipeline config's `known_tables` (three-part names) or the config says `flattened_by_source_layer: true`. Any other name is kept as given and listed under `limitations.unflatten_kept`: the original is usually a production name the target workspace does not have. The `kasal init` scaffold sets `false`. |
| `report_scope` | No | - | Scope table from Tool 90 (injected in a flow); completed with `in_kasal`, `mirrored_as` and the review buckets |
| `enable_reconciliation` | No | `false` | Deploy and reconcile against Power BI each cycle (needs `warehouse_id`). Unset, a `warehouse_id` implies it; `false` switches the loop off, also with a `warehouse_id`. See [The reconciliation loop](#the-reconciliation-loop-comparing-with-power-bi) |
| `manual_overrides` | No | - | Hand-written SQL per fact table: `{"<table key>": [{"name", "expr", "original_name", "comment", "window"}]}` as a mapping or its JSON text (`name` and `expr` required). Same shape and effect as the `manual_overrides` section of the pipeline config (see [Config Guide](../UCMV_PIPELINE_CONFIG_GUIDE.md#manual_overrides)), and added to it. A malformed value stops the run with an error |

With `enable_reconciliation`, the output also carries the review list: `review_csv` (one row per measure), `review_summary` (per view), `review_overview` and `review_headline`. Their fields, statuses and the bar (`review_bar_pct`, default 90) are in [The reconciliation loop](#the-reconciliation-loop-comparing-with-power-bi). A view is compared by a joined table only when the model has an active relationship between that table and the fact; otherwise the fact's own join key is used. A view that has no period column but a date the model relates to a calendar is compared through that calendar's period. A measure deploy healing removed (`removed_on_deploy`) is counted once; its other entries (a secondary allocation's "Covered on primary table") carry the heal reason instead, the deploy error included, and `removed_on_deploy: <view>` in `untranslatable_items` (`reconciliation/healed_measures.py`). Before deploy, a `FILTER (WHERE ...)` written after a non-aggregate (`NULLIF(SUM(x), 0) FILTER (WHERE c)`, which Unity Catalog refuses) is moved onto the one aggregate inside it; with none or several the measure is refused (`sql_filter_clause.py`).

**A config reused for another target.** Config generation writes `config_target` (`{"catalog", "schema"}`), the target its `<catalog>.<schema>.<name>` placeholders were filled with. A run that writes elsewhere rewrites every name under that target to its own (`known_tables` excepted) and lists it in `limitations.config_target`: the config's target is where Kasal writes its own objects, so those names are Kasal's (`metric_view_utils/config_target.py`). A config without `config_target` is not rewritten; when an emitted view still joins a name under the config's other target, the answer's `warnings` names both targets and the joins.

**What the comparison leaves out, and says.** A dimension that is text on one side and a number on the other is compared as text; the view's result says so under `dimension_compared_as_text`, with the number of distinct values found on both sides (`"0100"` and `100` stay different). A Power BI measure that raises an error no longer fails its view: the failing query is halved until the erroring measures are known, they are listed under `pbi_error_measures` with Power BI's error text and counted in `summary.measures_pbi_error`, the review list gives the error as their reason, and the other measures are compared. Sign-in, permission, not-found, throttling and server errors are not split. The view fails only when none of its measures could be read. A measure Power BI answers with text that is not a number (`"N/A"`, an error value) is left out the same way, under `pbi_text_measures` with the number of such cells, counted in `summary.measures_pbi_text`. A measure Power BI gives no column for (every value blank) is compared as blank.

**Every view ends with a status.** Each view of the reconciliation result has `status`: `compared`, `not_compared` with a `reason`, or `dry_run`; `overall.views_by_status` counts them. The loop's answer adds `reconciliation_status` (`compared`, `not_deployed`, `not_compared`, with `counts`), and a run with any view not compared gets one warning naming them. The reasons and the rest of the result are in [The reconciliation loop](#reading-the-result). Rows with no period (fact rows that match no calendar row) are one key on both sides, the calendar's blank member, and are compared. The mapping of a view is read from its deployed YAML: the dimension names it has (a join key read through the join keeps its YAML name), and the table each join reads (its source), so two dimension tables that share a join alias are told apart. A supplied mapping that names a dimension the deployed view does not have is not used, and the view's reason says which.

**Joins without a Unity Catalog source are not emitted.** A dimension Power BI reads from a file, a sheet or the web has no table to join: a bare name (`Sheet1`, which the deploy would read as `<target>.Sheet1`) or the placeholder `<target>.<dimension>` where its ingestion task (`pbi_only_ingestion_tasks`) would load it. Such a join is removed before the view is written, with the dimensions and measures that read it; `limitations.dropped_dimension_joins` and the report's "Dimension Joins Not Emitted" table name the dimension, the reason and the measures that need it. Load the table and list it in `known_tables` to keep the join. A qualified name is not enough when the table's Power Query reads a file, a sheet, the web or rows of the model (known from `table_mquery_expressions`, comments left out): `<target>.Sheet1` is removed as well, unless it is a source-layer view or listed in `known_tables`. When the reconciliation loop heals a view whose deploy failed, it stores the healed definitions as the run's newest conversion-history row, and `kasal.sdk.artifacts` takes the loop's answer last, so `metric_views.json` holds what the loop deployed. In read mode a join is bound to the dimension's source view also when its source names the dimension's physical table under another catalog and schema (`<target>.cat__sch__x_mapping` for a table read from `main.test.cat__sch__x_mapping`).

**Join keys of different types are reported, not changed.** When the real column types of the source views are known (`source_columns_json` with `type`), a join whose key is a number on one side and text on the other (`572` and `0572` match nothing) is listed under `limitations.join_key_type_mismatches` and in `warnings`. Without the types, a join key the table's Power Query converts to text or a whole number (the view reads the physical column) is listed the same way.

**Problems of the run are warnings in the answer.** A source-layer statement whose request times out is sent once more; if it fails again, that view is a failure (`cycles[].deploy_failures`, key `source_layer:<table>`) and the loop goes on. The answer's `warnings` name the source-layer views that were not created and a loop that compared nothing (`deploy_failed`, `no_recon`). When the loop was wanted and did not run (missing input, or an error), the reason is in `reconciliation_skipped` and in `warnings`; a headless run lists `warnings` under `tool_warnings` in `result.json`. The run's status stays COMPLETED.

Pipeline config keys added for production readiness: `read_from_source_layer` and `source_layer_naming` (metric views read from the `src_<table>` views). Each measure now carries a `format` derived from its Power BI format string. See [Step 2: convert](./ucmv-production-readiness.md#step-2-convert).

**Rerun from a previous output.** The optional input `previous_output` takes the JSON a previous run returned. A measure that in that run sat in a deployed view, was compared with Power BI, reached `rerun_lock_pct` (pipeline config, default 99) on at least `rerun_min_cells` cells (default 10), was not removed by deploy healing, and whose DAX is unchanged keeps its previous SQL and window and is not sent to the LLM. Everything else is translated as usual; the output lists the reused measures in `reused_from_previous_run` (view → measure names) and the counts in `previous_run_pins`. A pinned measure is retranslated when the new view no longer has a column, join alias or measure its SQL reads, or when its window changed. Off unless `previous_output` is given.

**Source-view columns (read mode, with `enable_reconciliation`).** The metric views read one source-layer view per Power BI table, and the translation runs before those views exist, so the generator has to guess their columns from the Power Query. The loop therefore reads the real columns of the deployed source views once per run (`information_schema.columns`, through the deployer's session). Order: a first generation with the LLM off gives the source-layer DDL (the DDL does not depend on the translation); the layer is deployed; the columns are read; the real generation runs once, with the columns (`source_columns_json`). Later cycles reuse them. The DDL of the first generation is not the final DDL: with the columns known, calculated columns that translate become real columns and renamed columns change, so the views those change are created again in the first real cycle. The views whose DDL did not change are not created again. (Before 2026-12-14 the whole layer was re-created whenever any one view changed, which is why the benchmark built every view twice.) What the columns change: the fact's column set and each joined view's column set, so a dimension, measure or join that reads a column its view does not have is removed with a reason (`source_column_gaps` in the output); a measure keeps the placement it has without the columns when the real columns of that same view confirm the columns it relies on; a measure is moved only off a home whose real columns lack its columns, or given a home when it had none; a column named like the fact alias (`source`) is exposed as `source_` in the view and its references use the new name. A dimension whose join is removed is not replaced by a same-named dimension of another join. The output carries `source_columns_probe` (views deployed, views with columns). A partial answer is discarded: if the column query comes back in more than one chunk, or with fewer rows than it reports, no columns are used for that run, and a view the query returned nothing for keeps its parsed columns (no removal is judged on it). Pipeline config key `use_source_columns` (default `true`) switches all of this off: the loop then reads nothing and runs no pre-pass, the layer is still deployed, and the generator ignores any `source_columns_json` it is given. Use it to compare a run with and without the columns.

**Slicer selections as metric view parameters.** A measure that reads a disconnected slicer (`SELECTEDVALUE(T[c])` on a table with no relationship to the model) has no value of its own in a metric view, because a view has no slicer. With `selection_measures: parameter` (the default; the old key `slicer_parameters: true` is the same) the selection becomes a parameter of the view: a top-level `parameters:` block (name, `data_type: string`, default) and a measure that reads the parameter, for a `SWITCH` or `IF` on the selector as `CASE <param> WHEN 'A' THEN ... END`. The default is the alternate of `SELECTEDVALUE`, else `''` ("nothing selected"), written as a SQL literal (`default: "'Actual'"`, `default: "''"`). Until 2026-12-10 the default without an alternate was the first option the DAX compares with, which is not Power BI's value with nothing selected. Query the view as a function: `SELECT ... FROM cat.sch.view(selector => 'Budget')`; without an argument the default applies. The switches on the query's filters add `int` parameters with `default: 0`.

- Needs a SQL warehouse on DBR 18.2 or above. A view with parameters cannot be materialized.
- Not translated this way, each with its reason in the review list: see the list under "Measures that read a slicer or parameter".
- Not deployed live by this change: the `int` grouping parameters and the `''` default follow the public documentation; check one view on a DBR 18.2 warehouse before relying on them.
- The per-option measures of a decomposed `SWITCH` stay as they are; the parameter measure is an extra measure, named `<measure>__selector` only when an option already has the plain name.
- Parameter measures are deployed but not compared with Power BI: the review list shows them as `not_compared` ("no Power BI counterpart in the mapping"). Check them by hand before relying on them.
- The output lists candidates, counts and reasons under `limitations.slicer_parameters`.

**Measures on a table without a readable source.** Some Power BI tables have no source the generator can read, for example a `Table.Combine` of queries that are not loaded. A measure that aggregates such a table, or references such a measure, used to be placed on another fact that happens to have columns of the same name, and returned numbers that looked plausible and were wrong. These measures are now listed as `not_translated` with the reason "reads <table>, a table the generator has no source for", and under `limitations.sourceless_measures`. They become translatable when the table's source is supplied (the unloaded queries' sources from the model owner, or a service principal with admin read rights so the scan returns them). Pipeline config key `refuse_sourceless_measures` (default `true`); switch it off only to compare runs.

**A table that combines other queries of the model.** `Table.Combine({q1, #"q 2", ...})` over named queries of the model (shared expressions, typically each a `Value.NativeQuery` with steps after it) is read by the Pipeline Config Generator: each member is compiled to SQL from the model's expressions and parameter values (`m_exact_steps.py`; from the Admin Scanner, or from Fabric TMDL when the scanner is refused: TMDL writes a multi-line expression between three backticks or indented below its declaration, and `services/powerbi/tmdl_text.py`, the one TMDL expression reader, returns the M without the delimiters and the TMDL indentation), the table is the `UNION ALL` of the members, each projected onto the union of their columns with `NULL` for a column a member lacks (as M fills it; not every warehouse has `UNION ALL BY NAME`), and the table's own steps apply on top (`m_combine.py`). The `mquery_json` entry carries the union as its `transpiled_sql` with `"whole_source": true` (honoured only for one read-only SELECT): the source view reads it, and a view without the source layer inlines it. Only steps that keep the same rows are reproduced: the native query (parameters spliced, an unknown parameter refused); `if <parameter> > 0 then <FirstN step> else <step>` takes the branch the parameter's value selects (a null parameter takes the `else` branch and the run says so; a `Table.FirstN` by a parameter that has a value reads all rows, see "A source read past a row limit" under Approximations); `Table.SelectRows` with `each true`, or `and`/`or`/`not` over `[column] = literal` / `<>`; `Table.AddColumn` of a literal; `RenameColumns`, `SelectColumns`, `RemoveColumns`, `ReorderColumns`; `ReplaceValue` with `Replacer.ReplaceText` or `Replacer.ReplaceValue`; `UnpivotOtherColumns` / `Unpivot` (`UNPIVOT EXCLUDE NULLS`: M drops null values too); and the `TransformColumnTypes` conversions that have an exact SQL form. Anything else (a `Table.FirstN` that is taken, a computed column, a group, a join, a member the extract does not carry) leaves the table without a source, and every measure on it is refused with the member and the step in the reason, e.g. "reads Planning, a table the generator has no source for (its Table.Combine of a, b is not reproduced: Table.Combine member b: step 'Grouped' (Table.Group) is not reproduced)".

Comparisons inside a filter step follow M, not Spark: M never equals a number with text (`0 = "0000"` is false) and `null <> "x"` is true, while Spark casts the literal (`0 = '0000'` is true). The SQL tests the column's type (`typeof`) and compares in that type. A column the model types as text is cast to `STRING` in the union, as Power BI converts it on load; a number becomes text the way Spark writes it (`1.0` for a double, where Power BI writes `1`). When members disagree on a column's type, the union takes Spark's common type (text over a number). A native query that opens with a `--` comment is now read as SQL (it used to fall back to the raw table).

**Filter literals of another type than the column.** DAX compares a number only with a number and text only with text; `"0000" = 0` is an error in Power BI, not false ([DAX operators, "Coercing data types of operands"](https://learn.microsoft.com/en-us/dax/dax-operator-reference)). Spark casts instead, and not consistently: on a warehouse, `0 = '0000'` is true and `0 IN ('0000')` is false. A Power BI column is compared in its model type; when the model types a code as text and the Unity Catalog column is a number (a code stored as `0` where the report filters `"0000"`), Power BI holds the text `"0"` and the filter matches nothing. A combined table's text columns are cast, so the view holds `'0'` and agrees with Power BI. A single table's view reads the Unity Catalog column as it is, so a DAX `= "0000"` there runs as Spark's numeric comparison and can hold rows Power BI does not: compare such a measure with Power BI before relying on it. Kasal does not pad or otherwise normalise codes: the referee is Power BI on the same data, and on such a copy Power BI shows blank.

**Native queries in the source layer.** The SQL of a `Value.NativeQuery` is read from a Power Query text literal, and its escapes are decoded as the Power Query M language specification defines them: `""` is a double quote, `#(lf)`, `#(cr)`, `#(tab)` and lists such as `#(cr,lf)` are the control characters, `#(#)` is `#`, and `#(XXXX)` / `#(XXXXXXXX)` are Unicode code points (`m_text_literal.py`, used by every reader of an M literal, parameter values included). A sequence the specification does not define is left as written.

**Calculated columns in the source layer.** A calculated column exists only in the Power BI model, so the source view of its table does not have it, and every measure, dimension or join that reads it is removed. When the extract carries the column formulas (they come from the Admin Scanner; the service principal needs tenant read rights, otherwise the scan answers 401 and no formulas arrive), a row-level formula that translates to SQL is added as a column of the table's source view. Formulas with `RELATED`, `CALCULATE`, `LOOKUPVALUE` or `TODAY` are not translated and stay in `source_transform_todos`. An untranslated column is written into the view's SELECT as a `-- TODO calc column '<name>': <reason>` comment line and is not a column of the view; the SELECT stays valid whichever columns translate (none, some, or comments between columns). This matters most on a first deploy, when no view's columns are known yet and every calculated column is a TODO. Pipeline config key `calculated_columns_in_source_layer` (default `true`). Without the formulas the usual symptom is the review reason "a column, join or dimension it reads is not in the view".

---

## The reconciliation loop (comparing with Power BI)

With `enable_reconciliation`, the generator does not stop after one translation. It runs a loop: generate the views, deploy them to a SQL warehouse, compare each one with the live Power BI model cell by cell, and send the measures that disagree back into the next generation. The loop is `ucmv_iterative_recon.py` (the orchestrator), `metric_view_utils/reconciliation/loop.py` (the stop and best-cycle rules) and `ucmv_reconciliation_tool.py` (the comparison). The gate that starts it is `uc_metric_view_generator_utils/reconciliation_gate.py`.

- **When it runs.** `enable_reconciliation: true` runs it. Unset, a `warehouse_id` runs it. `false` switches it off, also with a `warehouse_id`. It also needs the Power BI workspace, the dataset and credentials (see [Parameters](#parameters-of-the-loop)). Without them the run is single-pass, and the answer says what is missing in `reconciliation_skipped` and `warnings`.
- **Cycles.** Each cycle regenerates, deploys and compares. The loop stops at the first rule that applies (see [When it stops](#when-it-stops)). `max_reconciliation_cycles` caps the cycles (default 5).
- **The warehouse changes too.** Every cycle deploys the views again under the same names. The loop does not redeploy the best cycle at the end. See [Stop and return](#when-it-stops).

```mermaid
flowchart TD
    G["Generate: all measures in cycle 1; later cycles: the feedback only"] --> D{"Deploy the views (CREATE OR REPLACE)"}
    D -- "no view went live, or no YAML" --> S1(["stop: deploy_failed"])
    D -- "at least one view live" --> H["Heal failed views: remove what the error names, redeploy"]
    H --> M["Build a mapping for each live view"]
    M --> R["Reconcile each view: Power BI DAX against warehouse SQL, cell by cell"]
    R --> P{"Any cell scored?"}
    P -- "no" --> S2(["stop: no_recon"])
    P -- "yes" --> B["Record the cycle and keep the best so far"]
    B --> T{"overall_cell_pct >= reconciliation_target_pct?"}
    T -- "yes" --> S3(["stop: target_reached"])
    T -- "no" --> C{"not above the previous cycle?"}
    C -- "yes" --> S4(["stop: converged"])
    C -- "no" --> N{"cycles left?"}
    N -- "no" --> S5(["stop: max_cycles"])
    N -- "yes" --> F["Feedback: measures below the bar, measures healing removed"]
    F --> G
```

### What a cycle does

1. **Generate.** The generator runs again with reconciliation off (the `_in_recon_loop` guard stops recursion). Cycle 1 translates every measure. A later cycle gets the feedback of the one before (see [What is repaired](#what-is-repaired-and-what-is-not)). In read mode (`read_from_source_layer`), the first cycle also deploys the source layer and reads the real columns of its views once per run (`source_columns_json`).
2. **Deploy.** The deployer writes each view with `CREATE OR REPLACE`. In read mode the source layer is deployed first, one view at a time: a source view is created again only when its own DDL changed since it was last attempted (`ucmv_recon_source_layer.py`, `deploy_changed_views`). A view that failed is not retried while its DDL stays the same.
   - A view that fails is healed (`ucmv_recon_heal.py`) and redeployed. A round removes what the error names: an unresolved column (with every measure and dimension that reads it), a named measure or dimension, a join whose table is not found (with what reads the join), a window on a missing dimension, a measure that reads a removed measure, or a `format` on a text or boolean value. Up to 8 rounds. An error that names no item is traced by deploying halves of the view's measures, at most 8 trial deploys per view.
   - A view still failing after healing is refused. Errors about the view's own source table, its catalog or schema, or permissions are never healed.
   - A cycle goes on when at least one view is live. When none is, or the generator produced no YAML, the loop stops with `deploy_failed`.
3. **Map.** For each live view, the loop builds a mapping from the deployed YAML and the translated measures (`reconciliation/mapping_assembly.py`): the period dimension (`fiscper`, `calmonth`, ... or a date the model relates to a calendar), a second dimension to compare by (company, country, plant or region first), and the Power BI measure each metric view measure came from. A view with no mapping is not compared; the reason is recorded. A combined view (`multi_fact_views`, or the cross-table union) is compared on its first fact. The generator's draft mappings (`pbi_fact_table: TODO`) are never compared, and `pbi_ucmv_mapping` lists only the views that deployed (refused and unsent views are left out). Every view is named by its `catalog.schema.view`: the calendar probe and the comparison read the deployed view, not the PBI table name.
4. **Reconcile, view by view** (`ucmv_reconciliation_tool.py`, called in-process):
   - **Dimension members** come from Power BI: `EVALUATE CALCULATETABLE(DISTINCT(<dimension>), <fact>)` through the Execute Queries API. The loop passes no member list, so the members are read again every cycle.
   - **Metric view side:** one statement on the warehouse, `SELECT <dimension>, <period>, MEASURE(<measure>) ... GROUP BY ...`, filtered to `reference_years` when they are set.
   - **Periods:** the distinct periods of the metric view side. The current, still open month is never compared (month grain).
   - **Power BI side:** `SUMMARIZECOLUMNS` by dimension and period, filtered to the members. Measures with a SWITCH, a calendar label or a per-period filter get their own queries. A timed-out query is retried measure by measure, then by period. A measure that still times out, or raises an error in Power BI, is left out and named.
   - **Cells:** one cell is one measure, one dimension member and one period. The two sides are joined on (dimension, period). A blank counts as 0 on its side.
   - **Aligned:** a cell is aligned when the difference is within the measure's tolerance. The default is absolute, 0.001, with a relative allowance for float noise. A relative tolerance is used when the mapping says so. Two blanks are aligned. A value on one side only is not.
   - **Shares:** a measure's `pct_aligned` is its aligned cells over its cells, rounded to one decimal. `measures_at_100` counts measures whose rounded share is 100. A view's `overall_cell_pct` is its aligned cells over its cells (two decimals). The loop's `overall_cell_pct` is the same figure over all views.
   - **The bar** is `review_bar_pct` (pipeline config, default 90). A measure at or above it is `reconciled` in the review list, below it `below_bar`. The same bar decides what is repaired. The stop target is a different number, `reconciliation_target_pct` (default 100).
5. **Record.** The cycle's figures go into `cycles[]`, and its overall percentage goes to the stop rules and the best-cycle choice.

### What is repaired and what is not

**Repaired.** The next cycle gets the feedback of a cycle that did not reach the target:

| Measure | Condition | What the generator gets |
|---|---|---|
| Compared, below the bar | `pct_aligned` under 90, and not a known Power BI defect (`percent_string_unscaled`) | A hint: the share of matching cells and up to three mismatches, `[dimension/period] UCMV=... vs PBI=...` |
| Removed by deploy healing | Healing took it out of its view | A hint: "was removed because the view failed to deploy: <error>" |

The hint reaches the DAX prompt as "PREVIOUS ATTEMPT MISMATCHED POWER BI — FIX IT", next to the Power BI DAX. The prompt carries the hint, not the previous SQL.

- **Only with LLM fallback.** The feedback is used only when `use_llm_fallback` is on. With it off, the rule translator gives the same SQL again, and the cycles repeat it. A flagged measure on the rule path goes to the LLM (`table_processor.py`).
- **The other measures keep their SQL.** In a cycle with feedback, the loop passes every other compared measure as a manual override with the comment "carried forward" (`_carry_forward_overrides`). It is not translated again.
- **A cycle without feedback** (every measure at or above the bar, but the total below target) runs the generator again with no feedback and no carry-forward. That is a full translation.

**Not repaired.** These get no feedback and no second attempt from the loop:

| Case | What the answer shows |
|---|---|
| Measure not compared: no Power BI counterpart in the mapping, a Power BI error, a text value, a timeout, a failed prior-year comparison | `review.csv` status `not_compared` with the reason. A column the model renamed fails the view's comparison, and the error names the column |
| View with no mapping: no period dimension, no second dimension, no translated measure, YAML that does not parse, prior-year measures not comparable | `reconciliation_status` `not_compared` with the reason (for example "set time_dimension by hand") |
| View with no period in Power BI: an empty table, or no closed period on either side | `not_compared` with the reason |
| Measure not translated | Not in the loop. The generator's normal path runs it again in each cycle, with the LLM if on. The loop adds no feedback for it |
| Own source table not found, catalog or schema not found, permission denied | `deploy_refused` with the error. Not healed |
| Column the source view does not have | **Not refused.** Healed by removal: the column's measures and dimensions go, and `removed_on_deploy` shows them |
| View the deployer does not send: no measure, or a source still a TODO placeholder | `deploy_not_sent`. Never compared, never refused |
| Views of a cycle that failed to deploy | Nothing is compared in that cycle |

## When it stops

The loop checks these rules after each cycle, in this order:

| `stop_reason` | Condition |
|---|---|
| `deploy_failed` | The cycle's deploy is not ok: no YAML, or no view went live. The best earlier cycle is kept |
| `no_recon` | Nothing was scored: no view had a mapping or a compared cell |
| `target_reached` | `overall_cell_pct` is at or above `reconciliation_target_pct` |
| `converged` | `overall_cell_pct` is not above the previous cycle's (the previous cycle, not the best) |
| `max_cycles` | Every cycle ran, and none of the rules above applied |

**Stop and return.**

- `best_cycle` and `best_pct` are the cycle with the highest `overall_cell_pct`. A tie keeps the earlier cycle. A cycle that failed to deploy is not a candidate.
- `best_by_view` gives each view's own best cycle (`pct`, `cycle`). The returned `yaml`, `pbi_ucmv_mapping` and `reconciliation.views` take each view from its best cycle. So `reconciliation.overall.overall_cell_pct` can be higher than `best_pct`, which is the best single cycle's figure.
- `deploy_refused` and `deploy_not_sent` are views removed from `yaml` and listed apart. After a `deploy_failed` stop nothing is listed as refused, so `yaml` stays as it was, to fix and redeploy.
- **The warehouse is not the best cycle.** Each cycle deploys over the same names, and nothing redeploys the best cycle afterwards. The views in the schema are those of the last cycle that deployed. To put the returned YAML live, run the deploy with `dry_run: false` on that run's `metric_views.json`. The loop stores the returned definitions as the run's newest conversion-history row, so that file holds them.

## Parameters of the loop

| Parameter | Where | Default | Meaning |
|---|---|---|---|
| `enable_reconciliation` | Tool | Unset | `true` runs the loop. `false` switches it off. Unset, a `warehouse_id` runs it |
| `max_reconciliation_cycles` | Tool | `5` | Most cycles. A value of 0 or less means 5. The loop runs at least one cycle |
| `reconciliation_target_pct` | Tool | `100` | Stop target for `overall_cell_pct`. A value of 0 or less means 100 |
| `review_bar_pct` | `config_json` | `90` | The acceptance bar: review list, repair threshold, per-view summary |
| `reference_years` | Tool | All years | Years both sides are filtered to. A JSON array or a comma list. Closed periods only, either way |
| `warehouse_id` | Tool | Required | SQL warehouse that deploys and queries the views |
| `workspace_id`, `dataset_id` | Tool | Required | Power BI workspace and semantic model |
| Power BI credentials | Tool | Required | One set: `access_token`; or `tenant_id`, `client_id` and `client_secret`; or `tenant_id`, `client_id`, `username` and `password` |
| `catalog`, `schema_name` | Tool | `main`, `default` | Where the views go. Use a scratch schema for a reconcile run |
| `llm_workspace_url` | Tool | Unset | Also the deployer's host override in the loop |
| `use_llm_fallback`, `llm_model` | Tool | `false` | Repair needs `use_llm_fallback: true` |
| `use_source_columns` | `config_json` | `true` | Read mode: read the real columns of the source views once per run. `false` skips it |
| `read_from_source_layer` | `config_json` | Off | Read mode: the views read the source layer, which the loop deploys each cycle when it changed |

The loop does not pass some of the comparison's options: `lock`, `statistics_only`, `scale_check`, `pbi_refresh_period` and `mv_refresh_period`. They keep their defaults (no warehouse lock, no statistics-only answer, no scale check, no refresh periods).

**Requirements.**

- **Databricks.** A SQL warehouse. The run's sign-in must create views in `catalog.schema_name` and run queries on the warehouse. The source tables the views read must exist.
- **Power BI.** The identity must query the semantic model through the Execute Queries API. The model must be in the workspace given.
- **Missing input** is named in `reconciliation_skipped`: `warehouse_id`, `workspace_id`, `dataset_id`, or the credentials (`metric_view_utils/reconciliation_prereqs.py`, `missing_reconciliation_inputs`).

## Reading the result

The loop's answer is the generator's answer. Its loop keys:

| Key | Meaning |
|---|---|
| `stop_reason`, `best_cycle`, `best_pct`, `best_by_view` | See [When it stops](#when-it-stops) |
| `cycles[]` | One entry per cycle, below |
| `reconciliation` | The final per-view results: `views` (each `status`; each measure with `pct_aligned`, `cells_total`, `cells_aligned`, `classification`, `sample_mismatches`) and `overall` (`cells_total`, `cells_aligned`, `overall_cell_pct`, `measures_at_100`, `total_measures`, `views_by_status`) |
| `reconciliation_status` | Every view of `yaml` once: `compared` (measures, cells, Power BI errors and text measures), `not_deployed` (the deploy error) or `not_compared` (the reason). `counts` adds them up |
| `reconciliation_skipped` | `null` when the loop ran. The reason, when it was wanted and did not run; the same text is in `warnings` |
| `yaml` | The definitions that deployed, each from its best cycle |
| `deploy_refused` | `{view: {error, yaml}}`: views the warehouse refused and healing did not fix |
| `deploy_not_sent` | `{view: {reason, yaml}}`: views the deployer did not send |
| `approximations_reconciled` | With `approximations: label`: `approximated`, `compared`, `at_or_above_bar`, `bar_pct`, and per approximated measure its `pct_aligned` |
| `review_bar_pct`, `review_summary`, `review_overview`, `review_headline` | The review list in figures. `review_summary` gives each view `at_or_above_bar`, `below_bar`, `not_deployed`, `not_compared` or `no_view` |
| `review_csv` | The review list, one row per measure (below) |
| `warnings` | Problems the run passed over: source-layer views not created, nothing compared, views not compared, views refused, views not sent |

`cycles[]` has one entry per cycle:

| Key | Meaning |
|---|---|
| `cycle`, `overall_pct`, `measures_at_100`, `total_measures` | The cycle's number and its totals |
| `failing_measures` | Measures below the bar this cycle. These are what the next cycle is asked to repair. Empty means nothing to repair |
| `deploy_ok` | Whether the cycle's deploy went through |
| `note` | The deploy's note, for example "2 of 3 views deployed; not reconciled: ..." |
| `deploy_failures` | `{view: error}`. Keys `source_layer:<table>` and `mapping:<view>` are not views |
| `deploy_healed` | `{view: ["measure x (error)", ...]}`: what healing removed |
| `reconcile_errors` | `{view: error}`: views whose comparison raised |
| `not_compared` | `{view: reason}`: views compared with no compared cell |

**`review.csv`** has one row per (view, measure) pair: a measure in a view's YAML, an untranslatable listing (one per table that lists it), or a measure removed on deploy. A row is not a Power BI measure: `kind` tells a column sum from a measure, and `scope` says whether a repeat of a measure listed on another table is `counted_elsewhere`, which the overview does not count again. The breakdown of a run's rows against its measures is in [Why the numbers differ](./benchmark.md#why-the-numbers-differ). Columns: `view`, `measure`, `kind` (`measure` or `column_sum`), `scope` (`in_scope`, `display`, `counted_elsewhere` or `helper`), `power_bi`, `status`, `pct_aligned`, `cells_aligned`, `cells_total`, `classification`, `approximation`, `used_on_visuals`, `reason`, `draft_sql` and `draft_objection`.

| `status` | Meaning |
|---|---|
| `reconciled` | Compared, at or above the bar |
| `below_bar` | Compared, below the bar. `classification` and the sample mismatches in `reconciliation` say why |
| `not_compared` | In a deployed view, not compared. `reason` says why |
| `removed_on_deploy` | Healing took it out of its view. `reason` has the deploy error |
| `not_deployed` | Its view did not deploy |
| `not_translated` | The DAX has no metric view expression. `reason` says why. `draft_sql` is a proposal only: it is never deployed |

A `column_sum` is one aggregate over one fact column, which the model has no measure for. A `display` measure is formatting or slicer logic, not a data measure. A `helper` is a measure the generator added for another (for example the prior-year part of a year-on-year measure). Each is counted once in `review_overview`.

**Statistics only.** `review.csv` and `review_summary` carry counts, shares and reasons, never a measure value. The loop does not pass `statistics_only`, so the `reconciliation` block still carries `sample_mismatches` with their values.

## Cost and time

- **Each cycle is a full generate, deploy and compare.** Cycle 1 is the slowest. With LLM fallback on, it calls the LLM for each untranslated measure. Later cycles call it only for the flagged measures.
- **Deploy** adds its healing rounds (up to 8) and their trial deploys (up to 8 per view).
- **Compare** runs, per view and per cycle: one dimension query, one warehouse statement, and the Power BI DAX for each query shape. Timeouts split a query into more queries.
- **Worst case** is `max_reconciliation_cycles` times all of the above.
- **Source layer (read mode).** The loop's views are plain views: `source_layer_materialized` defaults to `false` inside the loop (single-pass generate and the deployer keep `true`; see the [config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md)). Creating a plain view does not read the source data, so the layer costs little to create, and each view is created again only when its DDL changed. A materialized view is a full refresh at each CREATE: about 40 s per view on the 2026-12-14 benchmark (2X-Small serverless). The trade-off of plain views: a comparison statement runs the view's source chain each time, instead of reading a stored copy. The loop has not measured how much slower that is on a large fact. Row filters always need a materialized view. If a view of the other kind already exists under the same name (for example from an earlier single-pass run), it is dropped by its own name before the create, and the cycle's `note` says so ("dropped first (other kind): ...").

**Benchmark or migration.** A benchmark uses one cycle, so the result records the first translation. Measures are not repaired, and the result can be compared across runs. A migration uses more cycles, so the generator repairs what disagrees. A repaired result depends on how many cycles ran, so results with different cycle limits are not comparable. See [the benchmark](./benchmark.md).

## Worked example: a three-cycle reconcile run

The run below copies the template's `benchmark` run, names it `reconcile`, and sets `max_reconciliation_cycles: 3`. Its check copies `benchmark_check` and reads `reconcile/metric_views.json`. The other runs of the file stay as they are. Use a scratch schema: each cycle writes the views into it.

```yaml
runs:
  reconcile:
    definition: crews/crew_uc_metric_view_generator.json
    timeout_minutes: 240
    tool_configs:
      UC Metric View Generator:
        config_json: ${output:config/pipeline_config.json}
        measures_json: ${output:config/measures.json}
        mquery_json: ${output:config/mquery.json}
        relationships_json: ${output:config/relationships.json}
        visual_usage_index: ${output:config/visual_usage_index.json}
        implicit_column_measures: ${output:config/implicit_column_measures.json}
        report_scope: ${output:config/report_scope.json}
        result_as_answer: true
        unflatten_tables: false
        workspace_id: ${var:workspace_id}
        dataset_id: ${var:dataset_id}
        catalog: ${var:catalog}
        schema_name: ${var:schema_name}
        warehouse_id: ${var:warehouse_id}
        use_llm_fallback: true
        llm_model: databricks-claude-sonnet-4-5
        enable_reconciliation: true
        max_reconciliation_cycles: 3
        tenant_id: ${secret:tenant_id}
        client_id: ${secret:client_id}
        client_secret: ${secret:client_secret}
        admin_client_id: ${secret:admin_client_id}
        admin_client_secret: ${secret:admin_client_secret}

  reconcile_check:
    definition: crews/crew_metric_view_deployer.json
    timeout_minutes: 45
    tool_configs:
      Metric View Deployer:
        yaml_specs_json: ${output:reconcile/metric_views.json}
        catalog: ${var:catalog}
        schema_name: ${var:schema_name}
        warehouse_id: ${var:warehouse_id}
        mode: check
        dry_run: true
```

Run the configuration run first, because `reconcile` reads its files. After that the two names are enough:

```bash
kasal run config reconcile reconcile_check   # first time: reads the model
kasal run reconcile reconcile_check          # then: the loop, and the check of its last cycle
```

`--results` and `--compare-to` do not apply here. Only a run named `benchmark` records a benchmark result (see [benchmark flags](../headless-reference.md#benchmark-flags)).

**Reading the output.** Under `out/`:

- `reconcile/result.json`: the run. Its `result` field is the generator's answer. Depending on the run it is a JSON string or an object.
- `reconcile/review.csv`, `reconcile/report.md`: the review list and the report, written from that answer.
- `reconcile/metric_views.json`, `metric_views/<view>.yml`, `sql/<view>.sql`: the returned YAML, the best cycle per view.
- `reconcile_check/result.json`: the check of the views the schema holds now. That is the last deployed cycle, which may not be the returned best.

Stop reason and cycles:

```bash
jq '.result | if type == "string" then fromjson else . end
    | {stop_reason, best_cycle, best_pct,
       cycles: [.cycles[] | {cycle, overall_pct, failing: (.failing_measures | length), deploy_ok, note}]}' \
  out/reconcile/result.json
```

Review statuses, counted from `review.csv` (a CSV reader, because a reason can hold commas):

```bash
python3 -I -c 'import csv, collections, sys
rows = list(csv.DictReader(open(sys.argv[1], encoding="utf-8")))
print(collections.Counter(r["status"] for r in rows))' out/reconcile/review.csv
```

Read the `cycles` first. If `overall_pct` rose and `failing` fell, the repair worked. If `converged` ended the run, the second cycle did not improve on the first; check that `use_llm_fallback` was on. `below_bar` rows with a `classification` of `real_error` are the measures to read; `not_compared` and `removed_on_deploy` rows say why a measure is missing from the comparison.

## Example crew (JSON mode, full pipeline)

```json
{
  "name": "UCMV Generation",
  "tasks": [
    {
      "name": "Extract M-Query",
      "description": "Extract M-Query expressions from the Power BI workspace",
      "tool_ids": [74],
      "tool_config": {"74": {"workspace_id": "{workspace_id}", "dataset_id": "{dataset_id}", "tenant_id": "{tenant_id}", "client_id": "{admin_client_id}", "client_secret": "{admin_client_secret}"}}
    },
    {
      "name": "Extract Measures",
      "description": "Extract all DAX measures from the Power BI model",
      "tool_ids": [73],
      "tool_config": {"73": {"workspace_id": "{workspace_id}", "dataset_id": "{dataset_id}", "tenant_id": "{tenant_id}", "client_id": "{client_id}", "client_secret": "{client_secret}", "outbound_format": "uc_metrics"}}
    },
    {
      "name": "Extract Relationships",
      "description": "Extract table relationships",
      "tool_ids": [75],
      "tool_config": {"75": {"workspace_id": "{workspace_id}", "dataset_id": "{dataset_id}", "tenant_id": "{tenant_id}", "client_id": "{client_id}", "client_secret": "{client_secret}"}}
    },
    {
      "name": "Generate UC Metric Views",
      "description": "Generate UC Metric View YAML and SQL from the extracted Power BI data. Use the pipeline_config.json for join mappings and config overrides.",
      "tool_ids": [86],
      "tool_config": {
        "86": {
          "catalog": "my_catalog",
          "schema_name": "metrics",
          "config_json": "{pipeline_config_json}"
        }
      },
      "depends_on": ["Extract M-Query", "Extract Measures", "Extract Relationships"]
    }
  ]
}
```

---

## Example output

```json
{
  "yaml": {
    "fact_sales": "name: fact_sales_uc_metric_view\ncatalog: my_catalog\nschema: metrics\nsource: my_catalog.raw.fact_sales\ndimensions:\n  - name: Region\n    expr: \"`region`\"\nmeasures:\n  - name: Total Revenue\n    expr: \"SUM(`amount`)\"\n  - name: YoY Growth\n    expr: \"...\"\n"
  },
  "sql": {
    "fact_sales": "CREATE OR REPLACE METRIC VIEW my_catalog.metrics.fact_sales_uc_metric_view ..."
  },
  "stats": {
    "fact_sales": {
      "total": 45,
      "translated": 40,
      "untranslatable": 5,
      "base": 12,
      "dax": 28,
      "coverage_pct": "88.9%"
    }
  },
  "migration_report": "## Migration Report\n\n### fact_sales\n- 40/45 measures translated (88.9%)\n- 5 untranslatable (FORMAT patterns, display-only)\n..."
}
```

---

## Proven results

Tested against the SC Reporting project (26 fact tables, 470 measures):
- 20 of 23 reference views: **exact measure-level match**
- 3 of 23: **strict supersets** (more translated, zero missing)
- Translation rate: **93% business coverage**
- Runtime: **~30 seconds per run**

Compared cell by cell with Power BI on a production model (about 640 measures, 37 tables with measures, full run with `enable_reconciliation` and `slicer_parameters`, 2026-11-24):
- 527 measures in scope, 347 translated and in a deployed view
- 325 of those compared with Power BI, 302 at or above the 90 % bar; 23 below it, listed by name in the review list
- including plain column sums: 520 measures compared, 97.4 % of cells matching
- 31 views pass the deployer's validation, no deploy errors
- Not translated, by main reason: reads a table without a readable source (about 45), a column or join it reads is missing because calculated-column formulas were not available (about 50), needs a model change or is display logic (about 50), slicer measures the parameter rules decline (about 35)

---

## After generation

Pass the output directly to:
- **Tool 88** (Metric View Deployer) for validation and deployment
- Download YAML/SQL files from the Kasal UI result viewer

---

## Notes

- `config_json` is the key to improving translation rate. See the [Pipeline Config Guide](../UCMV_PIPELINE_CONFIG_GUIDE.md) and [Tool 90](./tool-90-pipeline-config-generator.md) for how to generate it
- LLM fallback (`use_llm_fallback: true`) can push translation rate from 70% to 85%+ on complex models, at the cost of non-determinism
- Each re-run with the same inputs produces identical output (without LLM fallback), safe to iterate
- SWITCH decompositions that need `switch_join_alias` / `switch_join_col` are reported as untranslatable while those config keys are still TODO markers; the rest of the run continues

## Opt-in snapshot of Power BI-only tables

Some tables have no warehouse source: an Excel, SharePoint or Web import, or a
`#table(...)` literal. Their measures cannot be put on a metric view, so the generator
lists them as `pbi_only_ingestion_tasks`. The snapshot step (package
`services/tools/pbi_snapshot_utils/`) can copy their rows out of Power BI into the
workspace.

**Status: the package is built and tested, but the generator does not call it yet.** Setting the keys below has no effect until it is connected (it needs a step before the pipeline with the Power BI login, the warehouse and the column types, and the source layer has to read the snapshot table).

**It copies data out of Power BI.** It is OFF by default.

| Config key | Default | Meaning |
|---|---|---|
| `pbi_snapshot_tables` | `false` | OPT-IN. When true, the rows of each listed PBI-only table are copied from Power BI into a Delta table in the run's source-layer schema. The copy is a snapshot: it is not refreshed. |
| `pbi_snapshot_max_rows` | `200000` | A table with more rows is skipped with the reason and stays an ingestion task. It is never partially loaded. Allowed: 1 to 5,000,000. |

**What is written.** Table `snap_<snake_table_name>` in the schema the run writes its
source layer to. Its table comment says it is a snapshot of the named Power BI table
taken at a given time (UTC) and not refreshed. Table properties: `kasal.pbi_snapshot = 'true'`
and `kasal.pbi_snapshot.taken_at`. Per table, the run output reports `rows`, `taken_at`
and `note: "snapshot, not refreshed"`. Nothing is created outside that schema; the schema
must exist.

**Reading Power BI (verified against Microsoft Learn, executeQueries page updated 2026-09-15).**
- At most 100,000 rows or 1,000,000 values per query, whichever is hit first; at most 15 MB
  per query; one table per query; 120 query requests per minute per user; DAX only (no
  INFO or DMV functions).
- A limit breach returns HTTP 200 with an error on the table and only the rows up to the
  limit. So the runner never trusts a row count: it compares the rows read with a
  `COUNTROWS` probe and refuses the table on any difference.
- Order and window: a table with a unique whole-number column is read by keyset pages
  (`TOPN(n, FILTER(T, key > last), key, ASC)`, 10,000 rows per page, bounded by the values
  limit). The next page starts after the largest key read, so a page cut short by the 15 MB
  limit loses nothing. A table without such a column is read in one query, and only when it
  fits one query. Otherwise it is refused.

**Refused, and written nothing** (the reason is in the output):
- row-level security applies to the table (a snapshot would show one identity's rows to everyone);
- its rows are embedded in the model (the source layer already emits them as SQL);
- over `pbi_snapshot_max_rows`, or more rows than the read can verify;
- a column type with no Databricks mapping (binary, variant, unknown); a value that does not match its type;
- the target name is taken by a table this tool did not create, or by a view.

**Types.** string to STRING; int64 to BIGINT; double and decimal to DOUBLE (the JSON
number's precision); boolean to BOOLEAN; dateTime to TIMESTAMP_NTZ (a value with a time
zone is refused). Values are typed literals: strings go through the shared SQL string
escaper, numbers are cast from quoted text, identifiers are backtick-quoted.

**Write order.** Check the target. Create a marked staging table. Insert in batches of 500
rows. Check the staged count equals the rows read. `CREATE OR REPLACE TABLE` the target from
the staging table, then drop the staging table. A failed drop is logged and does not hide the error.

**Not wired.** The module and its tests exist, but no generator run calls it yet. Wiring needs a
pre-pipeline step that has the Power BI token, the warehouse, and the model's column types,
and a change so the source-layer view of a snapshotted table reads the snapshot. Metric
views read the source layer only in read mode (`read_from_source_layer`).

**Known detection issue.** `detect_pbi_only_source` labels any `Binary.FromText` expression as
`tmdl_expression`, so "enter data" tables whose rows the source layer already emits are
listed as ingestion tasks. On one real model this was 23 of 27 listed tasks. The
snapshot step excludes them by decoding their rows, but the task list itself is unchanged.

## See also

- [Power BI integration hub](./README.md)
- [Tool 90 - pipeline config generator](./tool-90-pipeline-config-generator.md)
- [Tool 88 - metric view deployer](./tool-88-metric-view-deployer.md)
- [Pipeline config guide](../UCMV_PIPELINE_CONFIG_GUIDE.md)
- [End-to-end UCMV migration guide](./ucmv-migration-guide.md)

Back to the [Power BI integration hub](./README.md).
