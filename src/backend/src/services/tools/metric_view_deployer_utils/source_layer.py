"""The source layer the metric views read, created by the deployer before them.

In read mode the generator emits one view per Power BI table (``source_layer_ddl``) and the
metric views read those views. Only the reconciliation loop used to create them, so a
headless ``generate`` then ``deploy`` (and a flow that ends in the deployer) refused every
metric view that read a view which did not exist. This module hands that DDL to the deployer
and runs it through ``ucmv_recon_source_layer.deploy_source_layer``, the loop's own function.

The DDL comes from one of two places:

- ``source_layer_ddl_json``, the deployer's input: the generator's ``source_layer_ddl`` map,
  ``{table: {"ddl": ...}}``, as JSON (a headless run reads it from its generate run's files);
- the generator's answer in ``ucmv_output`` (a flow), when that answer says the metric views
  read the layer (``source_layer_read_mode``).

No DDL, or DDL for metric views that do not read the layer, means nothing is created.

The DDL is an input at a system boundary, so every statement is checked before it is sent:
one ``CREATE [OR REPLACE] [MATERIALIZED] VIEW`` of a three-part name, and no other statement
or data change in it. A statement that fails the check is reported and not sent.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Optional

from src.services.tools.metric_view_deployer_utils.yaml_specs import apply_catalog_remap
from src.services.tools.metric_view_utils.raw_fields import as_list, as_map
from src.services.tools.ucmv_recon_source_layer import (
    deploy_source_layer,
    planned_views,
)

_HEADER = re.compile(
    r"\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:MATERIALIZED\s+)?VIEW\s", re.IGNORECASE
)
# Quoted identifiers, string literals and comments are data or text, not SQL; they are
# blanked before the keyword check, so a column called `Update` is not refused.
_LITERAL = re.compile(r"`[^`]*`|'(?:[^'\\]|\\.)*'|\"[^\"]*\"|--[^\n]*")
_FORBIDDEN = re.compile(
    r"\b(?:DROP|TRUNCATE|DELETE|INSERT|UPDATE|MERGE|GRANT|REVOKE|ALTER|CALL|EXECUTE|COPY)\b",
    re.IGNORECASE,
)
_CREATE = re.compile(r"\bCREATE\b", re.IGNORECASE)
_MAX_REASON = 300


def refusal(ddl: str) -> Optional[str]:
    """Why a layer statement may not be sent, or None when it may be."""
    bare = _LITERAL.sub(" ", ddl)
    head = _HEADER.match(bare)
    if head is None:
        return "it is not a CREATE [OR REPLACE] [MATERIALIZED] VIEW statement"
    rest = bare[head.end() :]
    if ";" in bare or _CREATE.search(rest):
        return "it holds more than one statement"
    keyword = _FORBIDDEN.search(rest)
    if keyword is not None:
        return f"it holds {keyword.group(0).upper()}"
    return None


def _entries(raw: object) -> Mapping[str, object]:
    """The DDL map from ``source_layer_ddl_json`` (a JSON object, or the mapping itself)."""
    if raw is None or raw == "" or raw == "{}":
        return {}
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError as error:
            raise ValueError(
                f"Invalid JSON in source_layer_ddl_json: {error}"
            ) from None
        if not isinstance(parsed, Mapping):
            raise ValueError("source_layer_ddl_json is not a JSON object")
        return parsed
    if isinstance(raw, Mapping):
        return raw
    raise ValueError("source_layer_ddl_json is not a JSON object")


def _from_flow(ucmv_raw: object) -> Mapping[str, object]:
    """The layer DDL of a flow's generator answer, when the metric views read the layer."""
    if not ucmv_raw:
        return {}
    try:
        answer = json.loads(ucmv_raw) if isinstance(ucmv_raw, str) else ucmv_raw
    except ValueError:
        return {}  # the metric view YAML path reports an unreadable ucmv_output
    answer = as_map(answer)
    if answer.get("source_layer_read_mode") is not True:
        return {}
    return as_map(answer.get("source_layer_ddl"))


def plan_source_layer(
    explicit: object, ucmv_raw: object, remap_raw: object
) -> tuple[Optional["LayerPlan"], Optional[str]]:
    """``(plan, error)``: the layer to create before the metric views, or None when no DDL is
    given. ``error`` is set when ``source_layer_ddl_json`` is not a JSON object."""
    try:
        given = _entries(explicit) or _from_flow(ucmv_raw)
    except ValueError as error:
        return None, str(error)
    if not given:
        return None, None
    refused: dict[str, str] = {}
    texts: dict[str, object] = {}
    for table, raw in given.items():
        entry = as_map(raw)
        ddl = str(entry.get("ddl") or "")
        if entry.get("error") or not ddl.strip():
            refused[str(table)] = f"not emitted: {entry.get('error') or 'no DDL'}"
        else:
            texts[str(table)] = ddl
    texts = dict(apply_catalog_remap(texts, remap_raw))
    views, planning = planned_views({t: {"ddl": d} for t, d in texts.items()})
    refused.update(planning)
    names: dict[str, str] = {}
    sent: dict[str, str] = {}
    for table, (target, ddl) in views.items():
        names[table] = target.replace("`", "").lower()
        reason = refusal(ddl)
        if reason is None:
            sent[table] = ddl
        else:
            refused[table] = f"not sent: {reason}"[:_MAX_REASON]
    return LayerPlan(names, sent, refused), None


def _reads(yaml_text: str, view_name: str) -> bool:
    """Whether a metric view's YAML names the view (case and back-quotes ignored)."""
    text = yaml_text.replace("`", "").lower()
    return re.search(rf"(?<![\w.]){re.escape(view_name)}(?!\w)", text) is not None


class LayerPlan:
    """The source-layer views of one deploy: what to create, what was refused, what was made.

    ``create`` runs before the metric views; ``annotate`` names, on each metric view, the layer
    view it reads that is not in place; ``section`` is the ``source_layer`` part of the result.
    """

    def __init__(
        self, names: dict[str, str], sent: dict[str, str], refused: dict[str, str]
    ) -> None:
        self.names = names  # table -> view name (lower case, no back-quotes)
        self.sent = sent  # table -> statement that passed the check
        self.refused = refused  # table -> why it was not sent or emitted
        self.dry_run = False
        self.created = False
        self.deployed: list[str] = []
        self.failures: dict[str, str] = {}

    def create(
        self, tool: object, deploy_base: Mapping[str, object], dry_run: bool
    ) -> None:
        """Create the views; a dry run only records what it would create (no session)."""
        self.dry_run = dry_run
        self.created = True
        if dry_run:
            return
        report = deploy_source_layer(
            tool, {t: {"ddl": d} for t, d in self.sent.items()}, deploy_base
        )
        self.deployed = [str(table) for table in as_list(report.get("deployed"))]
        self.failures = {
            str(k): str(v) for k, v in as_map(report.get("failures")).items()
        }

    def missing(self) -> dict[str, str]:
        """``{table: reason}`` for every layer view that is not in place after the run."""
        out = dict(self.refused)
        if self.created and not self.dry_run:
            cause = self.failures.get("_session") or self.failures.get("_order")
            for table in self.sent:
                if table not in self.deployed:
                    out[table] = self.failures.get(table) or cause or "not created"
        return out

    def annotate(
        self, results: Mapping[str, object], wanted: Mapping[str, object]
    ) -> None:
        """On each metric view that reads a layer view not in place, name the view and the
        reason. The metric view is deployed anyway: it fails there, or succeeds on a view that
        already exists from an earlier run."""
        named = {
            self.names[t]: reason
            for t, reason in self.missing().items()
            if t in self.names
        }
        if not named:
            return
        for table, entry in results.items():
            text = wanted.get(table)
            if not isinstance(entry, dict) or not isinstance(text, str):
                continue
            hit = {view: reason for view, reason in named.items() if _reads(text, view)}
            if hit:
                entry["source_layer_failed"] = dict(sorted(hit.items()))

    def section(self) -> dict[str, object]:
        """The ``source_layer`` part of the result: one entry per layer view."""
        missing = self.missing()
        views: dict[str, dict[str, object]] = {}
        for table in [*self.names, *(t for t in self.refused if t not in self.names)]:
            entry: dict[str, object] = {"status": self._status(table, missing)}
            if table in self.names:
                entry["view_name"] = self.names[table]
            if table in missing:
                entry["message"] = missing[table]
            views[table] = entry
        out: dict[str, object] = {"dry_run": self.dry_run, "views": views}
        for key in ("_session", "_order"):
            if key in self.failures:
                out["error"] = self.failures[key]
        return out

    def _status(self, table: str, missing: Mapping[str, str]) -> str:
        if not self.created:
            return "not_created"
        if self.dry_run:
            return "validated" if table in self.sent else "error"
        if table in self.deployed:
            return "deployed"
        return "error" if table in missing else "not_created"
