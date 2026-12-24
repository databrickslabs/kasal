# Validation and security for upstream contributions

Run backend checks from `src/backend` with `uv sync --frozen` followed by
`uv run python run_tests.py`. The runner propagates test and quality-check
failures and does not skip missing quality tools. Run frontend checks from
`src/frontend`: `npm ci`, `npm run test:run`, `npm run lint`, and `npm run build`.
Tests must mock paid providers and cloud services; they must not depend on a
contributor's Databricks CLI credentials.

## Typing debt

The strict mypy configuration remains enabled. The readiness review of
`985ecf22` found 4,313 diagnostics across 566 backend files after correcting a
comment that prevented mypy from parsing the source. This is existing debt,
not a clean type-check result.

`check_types.py` compares the complete strict result to `mypy-baseline.json`.
It fails on new diagnostic counts per file/message, tool crashes, or missing
tools. Line numbers are excluded so formatting does not create false changes.
New modules have no allowance. The baseline must shrink as errors are fixed;
do not increase it to pass a contribution. Run `uv run mypy src` for all
remaining errors. Counts cannot distinguish two identical errors moved within
the same file, so code review still matters.

## Dependencies requiring continued review

The locked dependency audit currently reports one advisory without a published
fixed version. The audit workflow lists it explicitly and runs on pull requests
and weekly. It is a monitored exception, not a claim that the dependency tree is
vulnerability-free.

- **Pillow 13.0.0** (ImageMath integer division and modulo can raise a hardware
  exception; [GHSA-rr9w-vmjp-9cg9](https://github.com/advisories/GHSA-rr9w-vmjp-9cg9)).
  Only MLflow's matplotlib dependency pulls it in. Kasal never imports PIL and
  never evaluates ImageMath expressions.

Cleared by upgrades:

- **ChromaDB** (four advisories, no fixed release) and **orjson** (three) are no
  longer installed. CrewAI 1.15.54 made ChromaDB an optional extra, which Kasal
  does not install, and DSPy 3.5.1 dropped orjson.
- **DiskCache** pickle deserialization (PYSEC-2026-2447). DiskCache 5.6.4 is
  outside the advisory's range, but its code is the same as 5.6.3, so the real
  mitigations are elsewhere. DSPy 3.5.1, its only cache user in Kasal,
  restricts pickle deserialization by default (`restrict_pickle=True`). The
  Kasal MemAlign bridge disables caching on its LLM and embedder. LiteLLM's
  cache is `local` (in memory), and legacy `disk` settings fall back to memory.
  Redis remains available for shared caching.

Recheck published fixes and remove exceptions when an upgrade clears them.
Turning on a DSPy or LiteLLM disk cache, or evaluating ImageMath expressions,
requires reviewing this exposure assessment again.

## SQL text

Statements bind values as parameters. Names and Kasal-written fragments are built
with the composer in `src/backend/src/utils/sql_compose.py` (`SQL`, `Identifier`,
`Literal`, `AuthoredSQL`): a format field refuses a plain string, names are
validated and quoted when they are not plain, and values written into generated
SQL (metric views, returned scripts) are escaped per dialect. Ruff S608 reports no
string-built SQL outside tests and migrations.

In Databricks SQL a backslash is an escape inside `'...'`, and two adjacent
literals are read as one string, so `'It''s'` reads back as `Its`. Generated
Databricks SQL therefore writes a quote as `\'` and a backslash as `\\`
(`'It\'s'`); PostgreSQL and SQLite keep the standard doubled quote. Every helper
that writes a Databricks literal goes through the composer's `Literal`, and a
shared test checks that they all agree.

One feature runs SQL that someone else wrote: the Genie space checks run a space's
example queries and snippets to see whether they still work. That text enters as
`AuthoredSQL`, and each finished statement must pass `is_read_only_view_body`
(one `SELECT` or `WITH`, no side effects) before it is executed.

## Outbound connections

Tenant-supplied webhooks and A2A endpoints validate DNS at connection time and
connect to the validated numeric IP, preserving HTTP Host and TLS SNI. HTTPX
clients disable environment proxy mounts and redirects. Aiohttp webhook delivery
uses the same public-address policy in its resolver and closes it after use.
The existing event-trigger private-webhook deployment opt-in is retained;
operators enabling it intentionally permit private destinations.

Regression tests cover rebinding between preflight and connection, IPv6,
TLS hostname preservation, proxy environments, mixed DNS answers, and timeouts.
This does not replace deployment egress controls or a penetration test.
