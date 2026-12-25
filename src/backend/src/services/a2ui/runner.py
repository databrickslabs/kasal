"""Live-app adapter for the shared A2UI composer.

The composer itself (``src.services.a2ui.compose``) is portable and stdlib-only —
it takes an injected ``llm_call``. This thin adapter is the Kasal-side wiring:
it builds ``llm_call`` from Kasal's ``LLMManager`` (which already injects the
Kasal User-Agent telemetry header) and runs the blocking composer off the event
loop via ``asyncio.to_thread``. The exported app has its own equivalent wiring in
``agent_server/agent.py`` — same composer, different ``llm_call``.

Used post-answer by the execution runners (light + crew paths) to turn an
agent's text answer into a renderable A2UI surface. Never raises; returns a
surface dict, or ``None`` when A2UI is disabled or there is no text to render.
"""

import asyncio
import contextlib
import logging
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple, TypedDict

from src.services.a2ui import settings as a2ui_settings
from src.services.a2ui.compose import (
    compose_a2ui,
    guidance_for,
    load_catalog,
    resolve_catalog,
    resolve_directives,
    wants_rich_surface,
)
from src.services.a2ui.stream import DATA_COMPONENTS as _DATA_COMPONENTS
from src.services.a2ui.stream import SURFACE_ID, delete_surface_msg
from src.services.a2ui.stream_bridge import (
    ComposeStreamBridge,
    DeltaSink,
    stop_streaming,
)
from src.services.a2ui.structured_text import render_research_envelope
from src.services.settings.engine_settings import setting as engine_setting
from src.utils.model_config import DEFAULT_ENGINE_MODEL

if TYPE_CHECKING:
    from src.core.events.bus import Handler
    from src.core.llm.transport import OpenAICompletion
    from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)

# The catalog is the same for every run; load it once per process.
_CATALOG: Optional[Dict[str, Any]] = None


def _catalog() -> Dict[str, Any]:
    global _CATALOG
    if _CATALOG is None:
        _CATALOG = load_catalog()
    return _CATALOG


def a2ui_enabled() -> bool:
    """System kill switch (Configuration → Output design, system; default on).
    Off means off in every workspace, whatever the workspace switch says."""
    return bool(engine_setting("a2ui_enabled"))


async def compose_timeout(group_id: Optional[str] = None) -> float:
    """Seconds the chat path waits for a surface: the workspace's Output design
    override, else the system default."""
    return float((await a2ui_settings.for_group(group_id))["a2ui_compose_timeout"])


#: Outcomes that mean composition never ran: there was no answer to render, the
#: request implied no rich surface, or A2UI is off for the workspace. They are
#: the ordinary state of a prose conversation, so a trace row for each would add
#: one to EVERY chat turn to say that nothing happened. They still reach the
#: event bus — only the trace row is withheld.
_UNATTEMPTED_OUTCOMES = frozenset({"no_text", "no_rich_intent", "disabled"})


@dataclass(frozen=True)
class SurfaceScope:
    """Whose surface it is: the workspace and the run it belongs to.

    ``group_id`` picks the UIConfigurator that drives enabled + catalog +
    per-deliverable directives (the source of truth); omitted, composition falls
    back to the env flag + bundled catalog. ``execution_id`` files the outcome
    under its run (no id, no trace row).
    """

    group_id: Optional[str] = None
    execution_id: Optional[str] = None
    group_context: Optional["GroupContext"] = None

    @classmethod
    def for_run(
        cls,
        group_context: Optional["GroupContext"],
        execution_id: Optional[str] = None,
    ) -> "SurfaceScope":
        """The scope of a run that knows its caller only by ``group_context``."""
        group_id = group_context.primary_group_id if group_context else None
        return cls(group_id, execution_id, group_context)


@dataclass(frozen=True)
class SurfaceRequest:
    """What one ``compose_surface`` call is asked for, beyond the answer text.

    Attributes:
        query: the user's request this turn (the primary surfaceKind signal).
        purpose: agent/crew purpose (steers surface choice).
        hint: default surfaceKind hint (used only if the request implies none).
        model: model name to compose with (defaults to CREW_MODEL env or a
            sensible fallback). Resolved through ``LLMManager`` like any other call.
        scope: the workspace and run the surface belongs to.
        on_delta: optional sink for A2UI stream messages. Supplied, the surface is
            shipped progressively as it is generated instead of after the whole
            compose. Omitted, behavior is exactly as before: one surface, at the end.
        shell_shipped: the caller already put an instant shell frame on screen. It
            has to be RETRACTED on every path that ends without a surface, which
            is why this is threaded in rather than inferred.
    """

    query: str = ""
    purpose: str = ""
    hint: str = ""
    model: Optional[str] = None
    scope: SurfaceScope = field(default_factory=SurfaceScope)
    on_delta: Optional[DeltaSink] = None
    shell_shipped: bool = False


@dataclass(frozen=True)
class _SurfaceLabels:
    """What every outcome of one compose call is filed under.

    ``query`` and ``purpose`` are trace labels, not payloads, so they are
    truncated; ``execution_id`` is the run the trace row belongs to (no id, no
    row).
    """

    query: str = ""
    purpose: str = ""
    model: Optional[str] = None
    started_at: Optional[float] = None
    execution_id: Optional[str] = None
    group_context: Optional["GroupContext"] = None


class _SurfaceFacts(TypedDict):
    """What one outcome reports: the A2UISurfaceEvent fields, and the trace row."""

    outcome: str
    reason: Optional[str]
    surface_kind: Optional[str]
    component_count: Optional[int]
    query: Optional[str]
    purpose: Optional[str]
    model: Optional[str]
    duration_ms: Optional[float]


#: Trace-row writes in flight. A task the loop holds only weakly can be
#: collected before it runs, so each one is kept here until it finishes.
_PENDING_ROWS: "set[asyncio.Task[None]]" = set()


def _surface_facts(
    outcome: str,
    reason: str,
    surface: object,
    labels: _SurfaceLabels,
) -> _SurfaceFacts:
    """What one outcome reports, on the bus event and on the trace row alike."""
    if not isinstance(surface, dict):
        surface = {}
    declared = surface.get("components")
    return {
        "outcome": outcome,
        "reason": reason or None,
        "surface_kind": surface.get("surfaceKind"),
        "component_count": (
            len(declared) if isinstance(declared, (list, tuple)) else None
        ),
        # Truncated: these are trace labels, not payloads, and the answer they
        # describe is already recorded on its own row.
        "query": (labels.query or "")[:200] or None,
        "purpose": (labels.purpose or "")[:200] or None,
        "model": labels.model,
        "duration_ms": (
            round((_time_now() - labels.started_at) * 1000, 2)
            if labels.started_at is not None
            else None
        ),
    }


def _emit_surface_event(
    outcome: str,
    *,
    reason: str = "",
    surface: object = None,
    labels: Optional[_SurfaceLabels] = None,
) -> None:
    """Announce what composition decided, on the bus and therefore in the trace.

    Every outcome, not just the successful one: composition is a series of quiet
    gates (A2UI off for the workspace, no rich intent in the request, a prose
    fallback, a dashboard with no data in it) and each one silently returned
    plain text. "Why did I not get a rich surface?" had no answer anywhere in
    the run — no event, no span, no trace row.

    Never raises. Observability must not be able to fail a run, and this one sits
    on the answer path of every chat turn.
    """
    labels = labels or _SurfaceLabels()
    try:
        facts = _surface_facts(outcome, reason, surface, labels)
    except (TypeError, AttributeError) as facts_err:  # a label of the wrong type
        logger.debug("[a2ui] surface event not built: %s", facts_err)
        return
    _announce(facts)

    # The bus alone does not reach the trace here: the crew path composes in the
    # parent AFTER the subprocess that owns the OTel bridge has exited, and the
    # light path's writer only handles memory/LLM/tool events. Write the row
    # against the originating run directly (services.trace.writer) so it lands
    # INSIDE that run's trace instead of vanishing — or worse, being picked up by
    # whichever other run happens to have handlers on the global bus.
    if labels.execution_id and outcome not in _UNATTEMPTED_OUTCOMES:
        _schedule_trace_row(labels.execution_id, facts, labels.group_context)


def _announce(facts: _SurfaceFacts) -> None:
    """Put the outcome on the event bus; a failure is logged, never raised."""
    try:
        from src.core.events.bus import event_bus
        from src.core.events.types import A2UISurfaceEvent

        event_bus.emit(None, A2UISurfaceEvent(**facts))
    except Exception as emit_err:  # noqa: BLE001
        logger.debug("[a2ui] surface event not emitted: %s", emit_err)


def _schedule_trace_row(
    execution_id: str, facts: _SurfaceFacts, group_context: Optional["GroupContext"]
) -> None:
    """Write the outcome's row into the run's trace, without waiting for it."""
    label = facts["reason"] or facts["outcome"]
    try:
        from src.services.trace.writer import write_rows

        task = asyncio.get_running_loop().create_task(
            write_rows(
                execution_id,
                [("a2ui_surface", "kasal.a2ui.compose", label, facts)],
                fallback_source="A2UI",
                fallback_context=label,
                group_context=group_context,
            )
        )
    except RuntimeError:
        # No running loop (a sync caller): the bus event still fired.
        logger.debug("[a2ui] no running loop; surface trace row skipped")
        return
    except Exception as trace_err:  # noqa: BLE001
        logger.debug("[a2ui] surface trace not scheduled: %s", trace_err)
        return
    _PENDING_ROWS.add(task)
    task.add_done_callback(_PENDING_ROWS.discard)


def _time_now() -> float:
    return time.monotonic()


# Catalog/directive resolution is shared (stdlib-only) with the exported app so
# both resolve a workspace's UIConfig IDENTICALLY — see src.services.a2ui.compose.
# These thin adapters turn Kasal's pydantic UIConfigResponse into the plain dict
# view the shared resolvers expect, preserving the live runner's call surface.


def _cfg_dict(cfg: Any) -> Dict[str, Any]:
    """A plain dict view of a pydantic UIConfigResponse for the shared resolvers."""
    return {
        "id": getattr(cfg, "id", None),
        "catalog_type": getattr(cfg, "catalog_type", None),
        "catalog_json": getattr(cfg, "catalog_json", None),
        "style_json": getattr(cfg, "style_json", None),
    }


def _resolve_catalog(cfg: Any, default_catalog: Dict[str, Any]) -> Dict[str, Any]:
    """Pick the catalog the composer may use from the workspace UI config.

    Unconfigured workspaces (no saved row → ``cfg.id is None``) get the FULL
    bundled catalog so rich surfaces keep working out of the box — the schema's
    ``catalog_type`` default of "minimal" applies only once an admin saves a
    choice. (Delegates to the shared, export-shared resolver.)"""
    return resolve_catalog(_cfg_dict(cfg), default_catalog)


def _resolve_guidance(cfg: Any, query: str) -> str:
    """The per-deliverable directive sentence to inject for this turn (or "").

    The configurator persists style_json.directives keyed by deliverable; the
    shared resolver infers the deliverable from the request and injects ONLY that
    one so the prompt isn't bloated with every type's settings."""
    return guidance_for(resolve_directives(_cfg_dict(cfg)), query)


async def _resolve_config(
    group_id: Optional[str], query: str
) -> Tuple[bool, Optional[Dict[str, Any]], str, Dict[str, Any]]:
    """Resolve (enabled, catalog, guidance, settings) for this workspace.

    The UIConfigurator is the source of truth; the system defaults + bundled
    catalog are the fallback when there's no group or the lookup fails (UI
    formatting must never break a run). ``settings`` are the runtime knobs —
    compose attempts, streaming — with the workspace's overrides applied."""
    enabled = a2ui_enabled()
    catalog = _catalog()
    guidance = ""
    settings = a2ui_settings.effective()
    if not group_id:
        return enabled, catalog, guidance, settings
    try:
        from src.db.session import routed_scoped_session
        from src.services.settings.ui import UIConfigService

        async with routed_scoped_session() as session:
            cfg = await UIConfigService(session, group_id=group_id).get_config()
        enabled = enabled and bool(cfg.enabled)
        catalog = _resolve_catalog(cfg, catalog)
        guidance = _resolve_guidance(cfg, query)
        settings = a2ui_settings.effective(getattr(cfg, "settings_json", None))
    except Exception as exc:  # noqa: BLE001 — fall back to env + bundled catalog
        logger.warning(
            "[a2ui] workspace UI config lookup failed (%s); using defaults", exc
        )
    return enabled, catalog, guidance, settings


# Surface kinds a plain-prose answer degrades into (as opposed to explicitly
# requested rich kinds like quiz/mindmap). These are only worth an
# envelope when they carry real data — see `compose_surface`.
_DATA_SURFACE_KINDS = frozenset({"dashboard", "document"})


# The deliverable-component set now lives in ``stream`` — the STREAM gate needs
# the same list (a dashboard may not start streaming until it has proven it
# carries data), and two copies of it is exactly how Kanban ended up in the
# renderer and the catalog but not here, which silently drops every Kanban
# dashboard back to markdown.
def _has_data_component(surface: Dict[str, Any]) -> bool:
    """True if the surface contains at least one deliverable-bearing component.

    The composer emits a flat ``components`` array; each node's type is on
    ``component`` (with ``type`` accepted as an alias, mirroring the renderer)."""
    for comp in surface.get("components") or []:
        if not isinstance(comp, dict):
            continue
        if (comp.get("component") or comp.get("type")) in _DATA_COMPONENTS:
            return True
    return False


@dataclass(frozen=True)
class _ComposePlan:
    """What the gates decided a compose may use."""

    catalog: Dict[str, object]
    guidance: str
    settings: Dict[str, Any]  # a2ui_settings.effective(): the runtime knobs
    model_name: str


class _ComposerCall:
    """The composer's ``llm_call``: one LLM call per surface generation.

    Runs in the composer's worker thread, so a call cannot await its own trace
    write; each row is handed back to the event loop the compose started on.
    """

    def __init__(
        self,
        llm: "OpenAICompletion",
        model_name: str,
        labels: _SurfaceLabels,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._llm = llm
        self._model_name = model_name
        self._labels = labels
        self._loop = loop
        self.attempts = 0

    def __call__(self, messages: List[Dict[str, str]]) -> str:
        began = time.monotonic()
        out = self._call(messages)
        text = out if isinstance(out, str) else str(out)
        self.attempts += 1
        if self._labels.execution_id:
            self._trace(messages, text, began)
        return text

    def _call(self, messages: List[Dict[str, str]]) -> object:
        try:
            return self._llm.call(messages)
        except Exception as call_exc:
            # Streaming the compose must never cost the whole surface. If the
            # streamed call fails, degrade to a NON-streamed compose so the deck is
            # still produced (it just arrives at once). Without this, a streaming
            # error propagated into compose_a2ui and dropped the surface to plain
            # text on every model — the conversation_fallback seen even on Fable 5.
            if not getattr(self._llm, "stream", False):
                raise
            logger.warning(
                "[a2ui] streamed compose call failed (%s); retrying without "
                "streaming",
                call_exc,
            )
        try:
            self._llm.stream = False
        except Exception as stop_exc:  # noqa: BLE001
            logger.warning("[a2ui] could not turn streaming off: %s", stop_exc)
        return self._llm.call(messages)

    def _trace(self, messages: List[Dict[str, str]], text: str, began: float) -> None:
        """A request row and a response row, like every other LLM call.

        Each composer call gets its own rows: a compose can cost a surface call
        plus any correction pass, and they used to be a silent minute at the end
        of a run. One row can only report one length, so a lone "A2UI Compose
        (2,474 chars)" left the reader guessing whether that was sent or
        received. Stored WHOLE: the list response trims what it ships, so the
        size costs the browser nothing until someone opens the row.
        """
        try:
            from src.services.trace.writer import write_rows

            prompt = "\n\n".join(
                f"{m.get('role', '')}: {m.get('content', '')}" for m in messages
            )
            shared = {
                "llm_purpose": "a2ui_compose",
                "model": self._model_name,
                "attempt": self.attempts,
            }
            duration_ms = round((time.monotonic() - began) * 1000, 2)
            rows = [
                (
                    "llm_call",
                    "kasal.a2ui.llm_call",
                    prompt,
                    {**shared, "prompt": prompt},
                ),
                (
                    "llm_response",
                    "kasal.a2ui.llm_response",
                    text,
                    {**shared, "duration_ms": duration_ms},
                ),
            ]
            asyncio.run_coroutine_threadsafe(
                write_rows(
                    self._labels.execution_id,
                    rows,
                    fallback_source="A2UI",
                    fallback_context="a2ui compose",
                    group_context=self._labels.group_context,
                ),
                self._loop,
            )
        except Exception as call_trace_err:  # noqa: BLE001
            logger.debug("[a2ui] composer call trace skipped: %s", call_trace_err)


@dataclass
class _ComposeRun:
    """One compose_surface call: what it was asked, and how it reports."""

    text: str
    request: SurfaceRequest
    labels: _SurfaceLabels

    async def run(self) -> Optional[Dict[str, object]]:
        plan = await self._plan()
        if plan is None:
            return None
        try:
            from src.services.llm.manager import LLMManager

            # temperature=0 for deterministic, well-formed JSON. LLMManager injects
            # the Kasal User-Agent header automatically.
            llm = await LLMManager.get_llm(plan.model_name, temperature=0)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "[a2ui] could not build composer LLM (%s); keeping plain text", exc
            )
            await self._give_up(
                "composer_unavailable", f"the composer LLM could not be built: {exc}"
            )
            return None
        return await self._compose(plan, llm)

    # -- gates --------------------------------------------------------------
    async def _plan(self) -> Optional[_ComposePlan]:
        """Run the gates before any LLM is built; None when one of them closed."""
        if not (self.text or "").strip():
            await self._give_up(
                "no_text", "the answer was empty, so there was nothing to render"
            )
            return None

        # The UIConfigurator (per workspace) is the source of truth: whether A2UI
        # is on, which component catalog the composer may use, and the
        # per-deliverable settings.
        query, purpose = self.labels.query, self.labels.purpose
        enabled, catalog, guidance, settings = await _resolve_config(
            self.request.scope.group_id, query
        )
        if not enabled or not catalog:
            await self._give_up(
                "disabled",
                "A2UI is off for this workspace, or its component catalog is empty",
            )
            return None

        # Skip building an LLM entirely when this turn obviously won't produce a
        # rich surface — keeps plain-prose answers fast (important on a single
        # local model) and leaves the result as a plain string. The agent goal /
        # crew purpose is folded into the intent signal so a rich deliverable in
        # the purpose fires even when the user's chat prompt itself carries no
        # rich-intent keyword.
        from src.services.decisions.output import surface_kind

        kind = (
            await surface_kind(
                query, purpose, self.text, group_id=self.request.scope.group_id
            )
            if not self.request.hint
            else None
        )
        if kind is None:
            rich = wants_rich_surface(self.text, f"{query}\n{purpose}")
        else:
            rich = kind != "plain"
        if kind and rich:
            guidance += f"\nRequested deliverable: {kind}."
        if not rich:
            await self._give_up(
                "no_rich_intent",
                "neither the request nor the agent's purpose implies a rich surface, "
                "so the answer stays plain text",
            )
            return None
        # DEFAULT_ENGINE_MODEL is the installed model in Apps.
        model_name = self.labels.model or DEFAULT_ENGINE_MODEL
        return _ComposePlan(catalog, guidance, settings, model_name)

    # -- composition --------------------------------------------------------
    async def _compose(
        self, plan: _ComposePlan, llm: "OpenAICompletion"
    ) -> Optional[Dict[str, object]]:
        loop = asyncio.get_running_loop()
        bridge, handler = self._open_stream(llm, plan.settings, loop)
        try:
            surface = await asyncio.to_thread(
                compose_a2ui,
                self.text,
                self.labels.purpose,
                self.request.hint,
                self.labels.query,
                llm_call=_ComposerCall(llm, plan.model_name, self.labels, loop),
                catalog=plan.catalog,
                enabled=True,
                retries=int(plan.settings["a2ui_compose_retries"]),
                guidance=plan.guidance,
                stream=bridge,
            )
        except Exception as exc:  # noqa: BLE001 — UI composition must never break a run
            logger.warning(
                "[a2ui] compose_surface failed (%s); keeping plain text", exc
            )
            if bridge is not None:
                bridge.retract()
            self._skip("compose_failed", f"the composer raised: {exc}")
            return None
        finally:
            stop_streaming(handler)
        return self._deliver(surface, bridge)

    def _open_stream(
        self,
        llm: "OpenAICompletion",
        settings: Dict[str, Any],
        loop: asyncio.AbstractEventLoop,
    ) -> Tuple[Optional[ComposeStreamBridge], Optional["Handler"]]:
        """Progressive delivery, when the caller can take it.

        Opting the composer LLM into streamed completions makes the engine emit
        LLMStreamChunkEvent per delta; the bridge parses those into A2UI messages
        and ships them. Everything here is best-effort: if any of it fails the
        composer runs silently and the surface is delivered once. Kill switch:
        Output design → Advanced → Stream surfaces.
        """
        if self.request.on_delta is None or not settings["a2ui_streaming"]:
            return None, None
        try:
            llm.stream = True
            bridge = ComposeStreamBridge(
                SURFACE_ID, self.request.on_delta, loop, llm, settings
            )
            # The shell is already on screen, so the bridge must count it as
            # sent — otherwise `retract()` would decide there was nothing to
            # take back and leave the empty frame there.
            if self.request.shell_shipped:
                bridge.sent = 1
            from src.core.events import LLMStreamChunkEvent
            from src.core.events.bus import event_bus

            handler = bridge.on_chunk
            event_bus.register_handler(LLMStreamChunkEvent, handler)
        except Exception as stream_err:  # noqa: BLE001
            # WARNING, not debug: this is the switch that turns the whole feature
            # off, and it failing silently is indistinguishable from a slow model.
            logger.warning(
                "[a2ui] streaming NOT enabled (%s); the surface will arrive in one piece",
                stream_err,
            )
            return None, None
        return bridge, handler

    def _deliver(
        self, surface: object, bridge: Optional[ComposeStreamBridge]
    ) -> Optional[Dict[str, object]]:
        """Keep a genuinely rich surface; take back anything else that streamed."""
        kind = surface.get("surfaceKind") if isinstance(surface, dict) else None
        # The composer falls back to a markdown 'conversation' surface when it
        # can't build a rich one; treat that as "no rich surface" so the result
        # stays a plain string rather than a redundant envelope around the same
        # prose. Streaming commits early, so the reader may already be looking at
        # a surface that is not going to be delivered.
        if not isinstance(surface, dict) or kind in (None, "conversation"):
            if bridge is not None:
                bridge.retract()
            self._skip(
                "conversation_fallback",
                "the composer produced prose rather than a rich surface",
                surface=surface if isinstance(surface, dict) else None,
            )
            return None
        # A rich-intent keyword in the request (e.g. an "analytics"/"billing"
        # Genie crew) fires the composer even when THIS answer is just prose — a
        # greeting, a clarification, a Genie space overview. For the data-oriented
        # kinds a prose answer degrades into (dashboard/document), a Text-only
        # surface renders the SAME words twice: once as the chat bubble (the
        # `text` field) and once inside the surface. Require an actual data
        # component — Chart/Table/Stat/KeyValue/Grid — for those kinds so plain
        # prose stays in the chat transcript and only genuine graphs/tables
        # become a deliverable. Explicitly-requested rich kinds
        # (quiz/mindmap/flashcards/map) are legitimately non-tabular, so they are
        # never gated on data content.
        if kind in _DATA_SURFACE_KINDS and not _has_data_component(surface):
            # The streamer holds these kinds back until they prove they carry
            # data, so normally nothing shipped and this retraction is a no-op. It
            # stays because the two gates are not identical: the streamer judges a
            # PARTIAL surface.
            if bridge is not None:
                bridge.retract()
            self._skip(
                "no_data_component",
                f"a {kind} surface carried no Chart/Table/Stat "
                "component, so it would have repeated the answer's own words",
                surface=surface,
            )
            return None

        # Make the reader's copy exactly the stored one: the stream may hold a
        # superseded revision (a design-lint retry rewrites the whole deck) or
        # simply less than the whole.
        if bridge is not None:
            try:
                bridge.commit(surface)
            except Exception as commit_err:  # noqa: BLE001
                # The surface IS composed; the stream just failed to deliver the
                # final copy. Keep the surface — the result envelope carries it —
                # rather than dropping the whole thing to prose.
                logger.warning(
                    "[a2ui] final stream commit failed (%s); "
                    "surface kept for the result envelope",
                    commit_err,
                    exc_info=True,
                )
        self._skip("composed", "", surface=surface)
        return surface

    # -- reporting ----------------------------------------------------------
    def _skip(
        self, outcome: str, reason: str, surface: Optional[Dict[str, object]] = None
    ) -> None:
        """Report an outcome: on the bus and in the trace, and in the run's Logs
        tab when nothing was delivered."""
        _emit_surface_event(outcome, reason=reason, surface=surface, labels=self.labels)
        # Every non-delivery is one line in the run's Logs tab. Several of these
        # outcomes are deliberately NOT traced (plain-prose turns would drown
        # the trace), which left "why did my mindmap come back as text?" with
        # no answer anywhere a user could look.
        execution_id = self.labels.execution_id
        if outcome != "composed" and execution_id:
            # Best-effort: a failed log line must not block the run.
            with contextlib.suppress(Exception):
                from src.services.execution.logs.queue import enqueue_log

                enqueue_log(
                    execution_id=execution_id,
                    content=f"UI surface not delivered ({outcome}): {reason}",
                    group_context=self.labels.group_context,
                )

    async def _give_up(self, outcome: str, reason: str) -> None:
        """A gate closed before composing: take the shell back and say why."""
        await self._retract_shell()
        self._skip(outcome, reason)

    async def _retract_shell(self) -> None:
        """Take back an instant shell on a path that will deliver no surface.

        The shell ships before the agent runs, so it is on screen for every
        bail-out — an empty frame left behind by a turn that answered in prose
        would be the most visible bug this feature could have.
        """
        if not self.request.shell_shipped or self.request.on_delta is None:
            return
        try:
            await self.request.on_delta(delete_surface_msg(SURFACE_ID))
        except Exception as err:  # noqa: BLE001
            logger.debug("[a2ui] shell not retracted: %s", err)


async def compose_surface(
    text: str,
    *,
    request: Optional[SurfaceRequest] = None,
) -> Optional[Dict[str, Any]]:
    """Compose an A2UI surface from ``text`` for the live app.

    Args:
        text: the agent's final answer.
        request: what to compose for and where to send it; see ``SurfaceRequest``.
            Omitted, the surface is composed with no request signal, for no
            workspace, and returned whole.

    Returns:
        A surface dict, or ``None`` if A2UI is disabled / there is nothing to render.
        Every "no rich surface" path returns None so the caller keeps the result a
        PLAIN STRING (full back-compat): the envelope is used ONLY when a genuine
        rich surface (dashboard/mindmap/quiz/…) is produced.
    """
    request = request or SurfaceRequest()
    labels = _SurfaceLabels(
        query=request.query,
        purpose=request.purpose,
        model=request.model,
        started_at=_time_now(),
        execution_id=request.scope.execution_id,
        group_context=request.scope.group_context,
    )
    return await _ComposeRun(text=text, request=request, labels=labels).run()


# --- Crew-path composition -------------------------------------------------
# The light-agent path composes its surface inline in execution_runner (it has the
# answer string + the chat query right there). The CREW path needs a little glue:
# a completed crew result may be a CrewOutput/dict rather than a string, and a crew
# has task definitions instead of a chat query — so we derive the rich-surface
# intent the same way the retired ``ui_emission`` did. These helpers keep both crew
# runners (threaded + process) DRY and identical to the light-agent behavior.


def _result_text(result: Any) -> str:
    """Best-effort plain text from a completed crew result.

    The crew runners persist whatever the executor returns — a plain string, a
    CrewAI ``CrewOutput`` (``.raw``), or a ``{result|text|raw|output}`` dict. The
    composer wants the answer text, the same way the light path feeds it ``answer``.
    """
    if result is None:
        return ""
    if isinstance(result, str):
        return result
    for attr in ("raw", "output"):
        val = getattr(result, attr, None)
        if isinstance(val, str) and val.strip():
            return val
    if isinstance(result, dict):
        for key in ("text", "result", "raw", "output"):
            val = result.get(key)
            if isinstance(val, str) and val.strip():
                return val

    structured = _structured_json(result)
    return structured if structured is not None else str(result)


def _structured_json(result: object) -> Optional[str]:
    """The JSON of a DECLARED structured output (a crew or task with output_pydantic).

    It has no `.raw`, so it used to fall through to ``str()`` and reach the
    composer as a repr: ``WebSearchResult(query='...', has_results=True)``. The
    composer reads text, and a repr is not the JSON that ``render_research_envelope``
    and the surface inference know how to work with — so a typed answer, the most
    structured thing a run can produce, was the one shape that could not become a
    surface.
    """
    dump = getattr(result, "model_dump_json", None)
    if not callable(dump):
        return None
    try:
        dumped = dump()
    except Exception as exc:  # noqa: BLE001 — formatting must not break a run
        logger.debug("[a2ui] could not serialize structured result: %s", exc)
        return None
    return dumped if isinstance(dumped, str) else None


def crew_intent_text(
    config: Optional[Dict[str, Any]], inputs: Optional[Dict[str, Any]] = None
) -> str:
    """Synthesize the rich-surface intent signal for the CREW path.

    ``compose_surface`` keys its "is a rich surface worth composing?" decision off
    the user's request (``query``). A crew has task definitions instead of a chat
    turn, so — exactly like the retired ``ui_emission`` did — we derive the signal
    from the crew/task text (and any user inputs). This drives both
    ``wants_rich_surface`` and per-deliverable guidance/theme inference.
    """
    parts: List[str] = []
    cfg = config or {}
    # ``run_name`` is what a FLOW config carries — it has no crew_name/name and
    # no `tasks` list, so without this a flow's signal was whatever happened to
    # be in `inputs`, and the composer declined to build anything.
    # ``user_message`` first: infer_deliverable is first-keyword-wins, and what
    # the person asked for outranks what the flow calls itself.
    for key in ("user_message", "crew_name", "name", "description", "run_name"):
        val = cfg.get(key)
        if isinstance(val, str) and val:
            parts.append(val)
    for task in cfg.get("tasks") or []:
        if isinstance(task, dict):
            for key in ("description", "expected_output", "name"):
                val = task.get(key)
                if isinstance(val, str) and val:
                    parts.append(val)
    parts.extend(_flow_node_text(cfg))
    parts.extend(val for val in (inputs or {}).values() if isinstance(val, str) and val)
    return "  ".join(parts)


def _flow_node_text(cfg: Dict[str, Any]) -> List[str]:
    """What a FLOW says about itself: its crew nodes and their task text.

    A flow's shape is nodes + edges, not a crew's tasks list, so the crew
    extraction above finds nothing in one. The deliverable a flow is building is
    named in its node labels and in the referenced crews\' task descriptions —
    "Create Presentation", "Mindmap" — which is exactly the signal
    ``wants_rich_surface`` needs.
    """
    parts: List[str] = []
    for node in cfg.get("nodes") or []:
        if not isinstance(node, dict):
            continue
        data = node.get("data")
        if not isinstance(data, dict):
            continue
        for key in ("label", "crewName"):
            val = data.get(key)
            if isinstance(val, str) and val:
                parts.append(val)
        for task in data.get("allTasks") or []:
            if isinstance(task, dict):
                for key in ("name", "description", "expected_output"):
                    val = task.get(key)
                    if isinstance(val, str) and val:
                        parts.append(val)
    return parts


def _crew_purpose(config: Optional[Dict[str, Any]]) -> str:
    """A short purpose string for the composer (steers surface choice)."""
    cfg = config or {}
    for key in ("crew_name", "name", "description", "run_name"):
        val = cfg.get(key)
        if isinstance(val, str) and val:
            return val
    return ""


async def wrap_result_with_surface(
    result: Any,
    *,
    config: Optional[Dict[str, Any]] = None,
    inputs: Optional[Dict[str, Any]] = None,
    scope: Optional[SurfaceScope] = None,
) -> Any:
    """Compose an A2UI surface for a COMPLETED crew result.

    Returns a ``{"text", "a2ui"}`` envelope when a rich surface is produced;
    otherwise returns ``result`` unchanged. This is the crew-path counterpart to
    the light-agent composition in ``execution_runner`` — so chat, Crew mode, API
    and schedules all render through the SAME composer + renderer, replacing the
    retired ``ui_emission`` prompt injection. Gated by the workspace UIConfigurator
    (off → unchanged) and surface-worthiness; never raises (UI formatting must not
    break a finished run).
    """
    text = _result_text(result)
    if not text.strip():
        return result
    # Deep Research's output_schema routes through output_json, which rewrites
    # `raw` to a JSON dump — so the composer was being handed a JSON document,
    # produced a prose-only `document`, and had it dropped by the data-component
    # gate. A dropped surface leaves the result a plain string, which is how raw
    # envelope JSON ended up in the chat. Render it first: the composer then sees
    # a markdown table and emits a Table, and the fallback text is readable
    # either way. See services/a2ui/structured_text.
    rendered = render_research_envelope(text)
    text = rendered or text
    from src.services.a2ui.compose import html_owned_intent

    query = crew_intent_text(config, inputs)
    # Same ownership gate as Chat: decks and diagrams render directly as HTML,
    # even if the model failed to include a language-labelled fence.
    if html_owned_intent(query):
        return result
    try:
        surface = await compose_surface(
            text,
            request=SurfaceRequest(
                query=query,
                purpose=_crew_purpose(config),
                model=(config or {}).get("model"),
                scope=scope or SurfaceScope(),
            ),
        )
    except Exception as exc:  # noqa: BLE001 — never break a completed run
        logger.debug("[a2ui] crew surface compose skipped: %s", exc)
        return result
    if surface:
        return {"text": text, "a2ui": surface}
    # No surface. Still return the rendered markdown when there was one — the
    # whole point is that a reader never sees the raw JSON, whether or not A2UI
    # produced a surface. `result` is returned untouched otherwise so a
    # non-envelope answer keeps its exact original shape.
    return rendered if rendered else result
