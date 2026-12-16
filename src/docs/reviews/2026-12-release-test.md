**Status: internal — release test report, not product documentation.**

# Release test, December 2026: Power BI → UC metric views, headless SDK, shared Lakebase schema

What was tested before the marketplace release, how, and with what result. It covers the Power BI → Unity Catalog metric view migration (in the app and through the headless pip SDK), the shared Lakebase schema, the Git-based deploy and the model list update.

Tested code: `feat/shared-schema-models-pr76` plus the follow-up fixes of PR #122 (head `e8163393e`). Test dates: 14–16 December 2026.

## Verdict

**Ready for release**, once PR #122 is merged and the branch is merged into `main` with CI green. Every check below ran locally or live from the PR branch; GitHub CI has not run on this code yet.

## How it was tested

- **Models.** A production Power BI model with 470 measures, 60 Power Query sources and 81 relationships, compared live with Power BI. Plus the repository's benchmark models (`example_sales`, `sales_returns_sample`, `multi_fact_retail`, `multi_fact_triangle`, `regional_sales_sample`, `synthetic_retail`), offline and, for two of them, live against reference SQL on synthetic tables.
- **Headless.** A wheel built with `python src/package_pip.py`, installed into a fresh Python 3.11 venv, and driven with `kasal init`, `validate` and `run` (`config`, `generate`, `deploy`, `benchmark`, `benchmark_check`, `reconcile`, `pipeline`, the dashboard runs).
- **App.** A Databricks App deployed from Git, used in the browser and checked through its logs.
- **Bar.** A measure passes when at least 90 % of its compared cells match Power BI.

## Results

| Area | Result |
|---|---|
| Translation quality vs Power BI (benchmark, source layer, comparison loop) | 92.7–93.2 % of the real DAX measures at the 90 % bar across six reruns; on the final code 177 of 191, cells 97.4 % |
| `reconcile` (repair loop, 3 cycles) | Same level as the benchmark (93.3 %), converged after cycle 2 |
| Plain `generate` → `deploy` (no comparison loop) | 29 of 29 metric views; source layer 48 of 49 views (one source table absent from the test data); deploy 8.5 min |
| AI/BI dashboard | Published, 12 pages, 71 widgets, 30.5 % of the report's visuals rebuilt; also built from the deployed subset when some views fail |
| `pipeline` flow (config → views → validation → deploy → Genie) | COMPLETED; 29 of 29 views; Genie space on all 29 with sample questions from the views |
| Second model live (`sales_returns_sample`) | 34 of 34 measures, 869 of 869 cells against reference SQL |
| Offline translation, 6 repository models | Unchanged by every fix (byte-identical generator output where no fix applied) |
| Failure path | A failed run keeps the last good outputs, writes `.failed/`, warns every run that reads stale outputs, and exits 1 |
| App: page load | Historic sessions from ~2.7 MB to ~60 KB per load; `/workflow` from ~15 MB to ~4 MB |
| App: Power BI migration through the UI, run longer than one hour | Passed (manual test) |
| Shared Lakebase schema | Two installations on one schema: reads and writes both ways, no duplicates; switching an app back to its earlier schema and back again loses no rows |
| Fresh install | `pip check` clean; every dependency pinned to `uv.lock`; `init`, `validate`, `serve` work |
| Code | 33,106 backend unit tests and 54 integration tests passed, 5,144 frontend tests passed, mypy 0 new, architecture ratchets pass (baselines only lowered) |
| Shutdown | 0 database, event-loop, lock or token errors at exit across the final runs |

## Findings fixed during the test

Each is in PR #122 (or the branch before it), with a test that failed before the fix.

- **Read mode without the comparison loop.** Views named Power BI columns instead of the columns of the source views the generator itself creates (1 of 28 views deployed). The generator now reads each source view's columns from its own DDL, and treats untranslated calculated columns as absent. A new offline check reports any reference a view does not have.
- **Join aliases.** Two Power BI tables sharing a join alias mixed their columns. A dimension named like its join hid the join from the other dimensions (`INVALID_EXTRACT_BASE_FIELD_TYPE`).
- **Multi-fact views.** Measures are now written in definition order, and a trailing `FILTER` of an expanded `MEASURE()` is placed correctly.
- **Deploy.** Source views are created four at a time per dependency level. The template timeout is 120 min. The dashboard step creates its folder. The dashboard is built from the deployed subset when some views fail.
- **`pipeline` flow.**
  - The template run reads the source layer.
  - A race between an approval and the paused run's slot is closed (`DuplicateRunError`).
  - The flow's own time limit reaches its crews.
  - Genie data sources are sorted, as the API requires.
  - A space with no deployed view is refused before the API call.
  - A failed Genie step is reported as a failure.
- **Config.** The Power BI model definition is retried on transient errors; a degraded config is withheld instead of handed on.
- **Headless runtime.**
  - Event-loop deadlocks are fixed: authentication, OTel exporter, single-owner SQLite access.
  - Token renewal after one hour.
  - Context overflow from large answers.
  - Runs, log writers, pollers and background tasks are drained before the database closes.
  - Intermittent SQLite "SQL statements in progress".
- **Wheel.** Dependencies pinned to `uv.lock`, results named by build commit, `benchmark_deploy` in the template.
- **App.** Lazy canvases and previews, lean list payloads, no 30-second config polling, converter history in one call.
- **Shared schema from a local backend.** Owner role applied, tools seeder after the Lakebase swap, no development identity in a shared database.

## Decisions

- `benchmark_deploy` and the `pipeline` flow deploy for real, so `kasal validate` on a new project blocks until `warehouse_id` is set.
- After a partly failed deploy, the dashboard is built from the views that deployed; `coverage.md` names the missing ones and the command exits 1.
- A measure with a plain `/` is recorded as a stated difference (Infinity in Power BI, NULL in Databricks).
- A failed headless run keeps the last good outputs and warns.

## Known limits (not blockers)

- A deploy that times out reports no partial progress.
- Alembic has no baseline migration; the app builds its tables on startup.
- `src/deploy.py` cannot pass environment variables; switching an app back to its earlier schema needs `KASAL_DB_SCHEMA` in `app.yaml`.
- Some generated Genie sample questions are weak.
- Some measures are labelled "stated difference" although their cells match exactly.
- A flow whose `config` step fails still runs its later steps (and reports the failure).
- The comparison with Power BI needs the Power BI capacity running; a paused capacity shows as `Failed to open the MSOLAP connection`.
