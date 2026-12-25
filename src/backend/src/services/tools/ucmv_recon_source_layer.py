"""Deploy the generator's source layer before the metric views of a reconciliation cycle.

In read mode (``read_from_source_layer``) every metric view reads views of the source layer: one
view per Power BI table, built from its Power Query (``Value.NativeQuery`` SQL, applied steps).
The generator emits their DDL as ``source_layer_ddl`` but deploys nothing, so a metric view that
joins ``<target>.c_dim_calendar`` fails with "Invalid source" until those views exist.

This module runs that DDL through the deployer's own session (auth, host check, telemetry), in
dependency order (``ucmv_source_layer_utils.deploy_order``; the views of one dependency level
side by side), and reports every view that could not
be created. A view that fails does not stop the others; the metric views that read it fail on
deploy and say which source is missing.

A request that fails on the way (a read timeout, a broken connection) is a failure of that one
statement, not of the run: ``guarded`` sends it once more after a timeout and otherwise answers
like a failed statement. Every statement of this layer can be repeated (CREATE OR REPLACE,
CREATE SCHEMA IF NOT EXISTS, a column listing). Before, the exception left the reconciliation
loop altogether and the run ended as a plain single-pass generation.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor

import requests

from src.services.tools.metric_view_deployer_utils.deployer_contract import (
    LayerDeployer,
    _RunOptions,
)
from src.services.tools.metric_view_deployer_utils.sql_helpers import (
    SqlRunner,
    error_text,
    result_rows,
    sanitize_namespace,
    string_literal,
)
from src.services.tools.metric_view_deployer_utils.target_schema import (
    ensure_target_schema,
)
from src.services.tools.metric_view_utils.raw_fields import RawMap, as_list, as_map
from src.services.tools.ucmv_source_layer_utils.deploy_order import deploy_levels
from src.utils.sql_compose import SQL, Identifier

logger = logging.getLogger(__name__)

_TARGET = re.compile(
    r"\bVIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?((?:`[^`]+`|[\w-]+)(?:\.(?:`[^`]+`|[\w-]+)){2})",
    re.I,
)
_MAX_REASON = 300


def planned_views(
    ddl_map: Mapping[str, object],
) -> tuple[dict[str, tuple[str, str]], dict[str, str]]:
    """``{table: (target, ddl)}`` for every emitted view, and ``{table: reason}`` for the rest."""
    views: dict[str, tuple[str, str]] = {}
    failures: dict[str, str] = {}
    for table, raw in ddl_map.items():
        entry = as_map(raw)
        ddl = str(entry.get("ddl") or "")
        if entry.get("error") or not ddl.strip():
            failures[str(table)] = f"not emitted: {entry.get('error') or 'no DDL'}"[
                :_MAX_REASON
            ]
            continue
        target = _TARGET.search(ddl)
        if not target:
            failures[str(table)] = "not emitted: no view name in the DDL"
            continue
        views[str(table)] = (target.group(1), ddl)
    return views, failures


def view_fingerprint(entry: object) -> str:
    """Changes when one view's DDL (or its error) changes. Per view, so a change to one view
    re-creates that view only (a whole-layer fingerprint re-created every view)."""
    view = as_map(entry)
    digest = hashlib.sha256()
    digest.update(str(view.get("ddl") or "").encode())
    digest.update(b"\x00")
    digest.update(str(view.get("error") or "").encode())
    return digest.hexdigest()


def deploy_changed_views(
    deployer: object,
    ddl_map: Mapping[str, object],
    previous_report: Mapping[str, object],
    previous_fingerprints: Mapping[str, str],
    deploy_base: Mapping[str, object],
) -> tuple[RawMap, dict[str, str]]:
    """Create only the views whose DDL differs from the one last attempted.

    Returns ``(report, fingerprints)``: the report is ``{deployed, failures}`` for the whole layer
    as it now stands, and the fingerprints are the DDL each attempted view was created with. A
    view is recorded only when it was attempted (created or refused), so a view that was never
    reached (no session) is sent again on the next call. A view whose attempt failed is not
    retried while its DDL stays the same, as before.
    """
    current = {str(table): view_fingerprint(entry) for table, entry in ddl_map.items()}
    changed = {
        str(table): entry
        for table, entry in ddl_map.items()
        if previous_fingerprints.get(str(table)) != current[str(table)]
    }
    if changed:
        fresh = deploy_source_layer(deployer, changed, deploy_base)
    else:
        fresh = {"deployed": [], "failures": {}}
    fresh_deployed = [str(t) for t in as_list(fresh.get("deployed"))]
    fresh_failures = {str(k): v for k, v in as_map(fresh.get("failures")).items()}
    attempted = {t for t in changed if t in fresh_deployed or t in fresh_failures}

    # Views not touched this call keep their state; the others are replaced by ``fresh``.
    kept_deployed = [
        str(t)
        for t in as_list(previous_report.get("deployed"))
        if str(t) in current and str(t) not in changed
    ]
    kept_failures = {
        str(t): reason
        for t, reason in as_map(previous_report.get("failures")).items()
        if str(t) in current and str(t) not in changed
    }
    report: RawMap = {
        "deployed": kept_deployed + fresh_deployed,
        "failures": {**kept_failures, **fresh_failures},
        # Views of the other kind dropped by this call (before their create), table -> kind.
        "dropped": {str(t): str(k) for t, k in as_map(fresh.get("dropped")).items()},
    }
    fingerprints = {
        table: fp
        for table, fp in current.items()
        if table not in changed or table in attempted
    }
    return report, fingerprints


def guarded(runner: SqlRunner) -> SqlRunner:
    """``runner`` that never raises on a failed request: a timeout is tried once more, and a
    request that still fails is answered as a failed statement naming the cause."""

    def run(sql: str) -> Mapping[str, object]:
        cause = ""
        for last in (False, True):
            try:
                return runner(sql)
            except requests.Timeout as error:
                logger.warning(
                    "[UCMV] source layer: the request timed out (%s)%s",
                    type(error).__name__,
                    "" if last else ", trying once more",
                )
                cause = f"the request timed out twice ({type(error).__name__})"
            except requests.RequestException as error:
                logger.warning(
                    "[UCMV] source layer: request failed (%s)", type(error).__name__
                )
                cause = f"the request failed ({type(error).__name__})"
                break
        return {"success": False, "error": cause}

    return run


def layer_session(
    deployer: object, deploy_base: Mapping[str, object]
) -> tuple[str, str, SqlRunner | None, str]:
    """``(catalog, schema, SQL runner, error)`` for the deployer's session on the layer's
    namespace; the runner is None and the error set when no session opens."""
    catalog = sanitize_namespace(str(deploy_base.get("catalog") or "main"))
    schema = sanitize_namespace(str(deploy_base.get("schema_name") or "default"))
    opts = _RunOptions(
        catalog=catalog,
        schema=schema,
        host_override=str(deploy_base.get("databricks_host") or "") or None,
        warehouse_id=str(deploy_base.get("warehouse_id") or ""),
        preserve_grants=False,
        group_by=None,
        timing=False,
        slow_s=5.0,
    )
    open_session = getattr(deployer, "_open_session")
    runner, session_error = open_session(opts)
    return (
        catalog,
        schema,
        guarded(runner) if runner is not None else None,
        str(session_error or ""),
    )


_MATERIALIZED_CREATE = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?MATERIALIZED\s+VIEW\b", re.IGNORECASE
)


def _kind_of(ddl: str) -> str:
    """The information_schema table_type a view's DDL creates."""
    return "MATERIALIZED_VIEW" if _MATERIALIZED_CREATE.search(ddl) else "VIEW"


def _leaf(fqn: str) -> str:
    """The lower-case view name of a back-quoted or dotted name."""
    return fqn.replace("`", "").split(".")[-1].lower()


def drop_statement(existing_kind: str, fqn: str) -> str:
    """DROP of the view ``fqn`` as the kind it has now (``MATERIALIZED_VIEW`` or ``VIEW``)."""
    kind = "MATERIALIZED VIEW" if existing_kind == "MATERIALIZED_VIEW" else "VIEW"
    return f"DROP {kind} IF EXISTS {fqn}"


def existing_layer_kinds(
    runner: SqlRunner, catalog: str, schema: str
) -> dict[str, str]:
    """``{view name: table_type}`` of the materialized views and views in the layer's schema:
    one query. ``{}`` when it fails, and then no view is dropped (a wrong kind fails its create).
    """
    sql = (
        SQL(
            "SELECT lower(table_name), table_type "
            "FROM {catalog}.information_schema.tables "
            "WHERE lower(table_schema) = lower({schema}) "
            "AND table_type IN ('MATERIALIZED_VIEW', 'VIEW')"
        )
        .format(catalog=Identifier(catalog), schema=SQL(string_literal(schema)))
        .render("databricks")
    )
    outcome = runner(sql)
    if not outcome.get("success"):
        logger.warning(
            "[UCMV] source layer: existing views not read: %s",
            str(outcome.get("error") or "")[:_MAX_REASON],
        )
        return {}
    return {
        str(row[0]): str(row[1])
        for row in result_rows(outcome.get("data"))
        if len(row) >= 2 and row[0] and row[1]
    }


#: How many source-layer views are created at once, within one dependency level. Each
#: CREATE of a materialized view takes the warehouse 30-40 s, so 49 views one by one took
#: 30 minutes; the views of one level read none of each other. ``source_layer_concurrency``
#: of the deploy settings overrides it (1: one by one, as before).
DEFAULT_CONCURRENCY = 4
_MAX_CONCURRENCY = 8


def layer_concurrency(deploy_base: Mapping[str, object]) -> int:
    """``source_layer_concurrency`` of the deploy settings, 1..8; the default otherwise."""
    raw = deploy_base.get("source_layer_concurrency")
    try:
        value = int(str(raw)) if raw not in (None, "") else DEFAULT_CONCURRENCY
    except ValueError:
        return DEFAULT_CONCURRENCY
    return max(1, min(value, _MAX_CONCURRENCY))


def _create_view(
    runner: SqlRunner, fqn: str, ddl: str, existing: str | None
) -> tuple[bool, str, str]:
    """``(created, reason, kind dropped first)`` of one view's CREATE."""
    dropped = ""
    if existing and existing != _kind_of(ddl):
        # CREATE OR REPLACE does not change a view's kind: drop the old one by its own name.
        drop = runner(drop_statement(existing, fqn))
        if not drop.get("success"):
            reason = (
                f"could not drop the existing {existing.lower()}: {error_text(drop)}"
            )
            return False, reason[:_MAX_REASON], ""
        dropped = existing
    outcome = runner(ddl)
    if outcome.get("success"):
        return True, "", dropped
    return False, error_text(outcome)[:_MAX_REASON], dropped


def deploy_source_layer(
    deployer: object, ddl_map: Mapping[str, object], deploy_base: Mapping[str, object]
) -> RawMap:
    """Create the source-layer views. Returns ``{deployed: [...], failures: {table: reason}}``.

    The views are created level by level (``deploy_levels``): every view a view reads exists
    before it is created, and the views of one level are created side by side
    (``layer_concurrency``). The report lists them in dependency order either way."""
    views, failures = planned_views(ddl_map)
    if not views:
        return {"deployed": [], "failures": failures}
    try:
        levels = deploy_levels(views)
    except ValueError as error:
        return {"deployed": [], "failures": {**failures, "_order": str(error)}}
    if not isinstance(deployer, LayerDeployer):
        return {
            "deployed": [],
            "failures": {**failures, "_session": "no deployer session"},
        }

    catalog, schema, runner, session_error = layer_session(deployer, deploy_base)
    if runner is None:
        return {
            "deployed": [],
            "failures": {**failures, "_session": session_error},
        }
    ensure_target_schema(runner, catalog, schema)

    kinds = existing_layer_kinds(runner, catalog, schema)
    deployed: list[str] = []
    dropped: dict[str, str] = {}
    total = sum(len(level) for level in levels)
    workers = layer_concurrency(deploy_base)
    done = 0

    def create(table: str) -> tuple[bool, str, str]:
        fqn, ddl = views[table]
        return _create_view(runner, fqn, ddl, kinds.get(_leaf(fqn)))

    for level in levels:
        if workers > 1 and len(level) > 1:
            with ThreadPoolExecutor(max_workers=min(workers, len(level))) as pool:
                outcomes = list(pool.map(create, level))
        else:
            outcomes = [create(table) for table in level]
        for table, (created, reason, kind) in zip(level, outcomes, strict=False):
            done += 1
            logger.info(
                "[UCMV] source layer %d/%d: %s %s",
                done,
                total,
                table,
                "created" if created else "not created",
            )
            if kind:
                dropped[table] = kind
            if created:
                deployed.append(table)
            else:
                failures[table] = reason
    logger.info(
        "[UCMV] source layer: %d view(s) created, %d not", len(deployed), len(failures)
    )
    return {"deployed": deployed, "failures": failures, "dropped": dropped}


def deploy_layer_once(
    deployer: object, state: dict[str, object], deploy_base: Mapping[str, object]
) -> str:
    """Create the views whose DDL changed since they were last attempted; a note for the answer.

    ``state`` is the loop's source-layer state: ``ddl`` (this cycle's DDL), ``fingerprints`` and
    ``report``. It is updated in place.
    """
    ddl = as_map(state.get("ddl"))
    if not ddl:
        return "no source layer emitted"
    report, fingerprints = deploy_changed_views(
        deployer,
        ddl,
        as_map(state.get("report")),
        {str(k): str(v) for k, v in as_map(state.get("fingerprints")).items()},
        deploy_base,
    )
    state["report"] = report
    state["fingerprints"] = fingerprints
    ok = len(as_list(report.get("deployed")))
    failed = len(as_map(report.get("failures")))
    note = f"source layer: {ok} of {ok + failed} views created"
    dropped = as_map(report.get("dropped"))
    if dropped:
        note += f"; dropped first (other kind): {', '.join(sorted(dropped))}"
    return note


def with_layer_note(
    verdict: RawMap, layer_note: str, source_layer: Mapping[str, object]
) -> RawMap:
    """The deploy verdict with the source layer's failures and its note added."""
    failures = dict(as_map(verdict.get("failures")))
    for table, reason in as_map(as_map(source_layer["report"]).get("failures")).items():
        failures[f"source_layer:{table}"] = str(reason)
    key = "note" if verdict.get("ok") else "error"
    return {
        **verdict,
        "failures": failures,
        key: f"{layer_note}; {verdict.get(key) or ''}".strip("; ")[:1000],
    }
