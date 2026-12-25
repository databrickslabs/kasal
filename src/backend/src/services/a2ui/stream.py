"""Incremental (streaming) A2UI composition — parse a surface as it is generated.

The composer's LLM emits ONE large JSON object. Waiting for it means the reader
sees nothing for the whole call: measured 25-45s for a deck's outline pass plus
~140s for the deck itself. This module turns that single blob into a sequence of
small A2UI messages that can be shipped the moment each piece is complete, so a
presentation's slides appear one at a time instead of all at once at the end.

The message set mirrors the A2UI protocol's streaming model (v0.9.1 / v1.0):
JSONL, one top-level key per message, ``createSurface`` then ``updateComponents``
then ``updateDataModel``. That shape is not an accident of ours — A2UI is built
for exactly this, because its components are an ADJACENCY LIST (a flat array
whose parents name their children by id). A renderer holds them in a map and
rebuilds the tree at render time, so components may arrive in any order and a
child id that has not arrived yet simply renders as nothing and fills in later.
``A2UIRenderer.tsx`` already behaves that way, which is what makes progressive
rendering nearly free on the render side.

Two properties this module guarantees, because composition sits on the answer
path of every chat turn and must never be able to break a run:

* **It never raises.** Every entry point swallows its own errors and degrades to
  "no deltas" — the caller then ships the final surface exactly as it does today.
* **Replaying every emitted message reconstructs the final surface.** The stream
  is an optimisation, never a second source of truth; the validated surface at
  the end of ``compose_a2ui`` stays authoritative and supersedes the stream.
"""

from __future__ import annotations

import contextlib
import json
import re
from typing import Any, Callable, Dict, List, Mapping, Optional, TypedDict

from .incremental_surface import IncrementalSurfaceParser, PartialSurface

#: The A2UI dialect version stamped on every streamed message.
A2UI_VERSION = "v1.0"

#: The surface id every message in a run carries. A chat turn renders exactly one
#: composed surface, and the client routes by the SSE envelope's job id, so a
#: per-run id would buy nothing and risk the instant shell, the outline skeleton
#: and the streamed deck being read as three different surfaces.
SURFACE_ID = "a2ui"

# Components that make a surface a genuine DELIVERABLE (a real graph/table/number,
# a diagram, a map, a board, an image gallery). A dashboard/document surface with
# none of these is just prose wrapped in Text/Markdown and would render the answer
# twice (see the double-render rule in the A2UI CLAUDE.md). The data-viz + diagram
# + gallery components must be listed here or their surfaces get dropped back to
# plain text. Lives here rather than in ``runner`` because the STREAM gate needs it
# too — a dashboard cannot start streaming until it has proven it carries data.
DATA_COMPONENTS = frozenset(
    {
        "Chart",
        "Table",
        "Stat",
        "KeyValue",
        "Grid",
        "Forecast",
        "Graph",
        "Sequence",
        "Album",
        "Map",
        # Region shading and flow ribbons are genuine deliverables: omitted here,
        # their whole surface is dropped as "prose-only" and the answer silently
        # falls back to markdown (the Album bug in the A2UI checklist).
        "RegionHeatmap",
        "Sankey",
        # A board is a deliverable for the same reason a Table is: it carries
        # structured items, not prose. Omitting it would drop every Kanban
        # dashboard back to markdown.
        "Kanban",
    }
)

#: Surface kinds a plain-prose answer degrades into. These must prove they carry a
#: data component before anything is streamed for them — see ``SurfaceStreamer``.
GATED_SURFACE_KINDS = frozenset({"dashboard", "document"})


# ── Forgiving parse of a truncated surface ──────────────────────────────────
# A recursive-descent reader that raises `_Incomplete` the moment it runs out of
# input. Truncation is the NORMAL case here (we are parsing mid-generation), so
# it is a control-flow signal rather than an error: whatever was fully read before
# it fires is complete and safe to emit.


class _Incomplete(Exception):
    """The buffer ends mid-value. Everything read before this point is valid."""


def _loads(raw: str) -> object:
    """``raw`` as JSON, or `_Incomplete` when it does not parse yet."""
    try:
        return json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise _Incomplete from exc


def _string_end(s: str, quote_at: int) -> int:
    """The index just past the string opened at ``quote_at``, or -1 if still open."""
    n = len(s)
    j = quote_at + 1
    while j < n:
        c = s[j]
        if c == "\\":
            j += 2
            continue
        if c == '"':
            return j + 1
        j += 1
    return -1


def _container_end(s: str, start: int) -> int:
    """The index of the bracket closing the container at ``start``, or -1."""
    n = len(s)
    depth = 0
    j = start
    while j < n:
        c = s[j]
        if c == '"':
            j = _string_end(s, j)
            if j == -1:
                return -1
            continue
        if c in "{[":
            depth += 1
        elif c in "}]":
            depth -= 1
            if depth == 0:
                return j
        j += 1
    return -1


class _Reader:
    __slots__ = ("s", "i")

    def __init__(self, s: str, i: int = 0) -> None:
        self.s = s
        self.i = i

    def ws(self) -> str:
        s, n = self.s, len(self.s)
        while self.i < n and s[self.i] in " \t\r\n":
            self.i += 1
        if self.i >= n:
            raise _Incomplete
        return s[self.i]

    def take(self, ch: str) -> None:
        if self.ws() != ch:
            raise _Incomplete
        self.i += 1

    def string(self) -> str:
        """Read a complete JSON string, or raise if it is still open."""
        if self.ws() != '"':
            raise _Incomplete
        end = _string_end(self.s, self.i)
        if end == -1:
            raise _Incomplete
        raw = self.s[self.i : end]
        self.i = end
        result = _loads(raw)
        if not isinstance(result, str):  # a closed quote always parses to one
            raise _Incomplete
        return result

    def value(self) -> Any:
        """Read one complete JSON value. Raises `_Incomplete` if truncated."""
        c = self.ws()
        if c == '"':
            return self.string()
        if c == "{" or c == "[":
            return self._container()
        # number / true / false / null — complete only once a delimiter follows,
        # otherwise a buffer ending in "12" might really be "1234".
        s, n = self.s, len(self.s)
        j = self.i
        while j < n and s[j] not in ",}] \t\r\n":
            j += 1
        if j >= n:
            raise _Incomplete
        out = _loads(s[self.i : j])
        self.i = j
        return out

    def _container(self) -> Any:
        """Slice a balanced {...} / [...] and hand it to json.loads."""
        end = _container_end(self.s, self.i)
        if end == -1:
            raise _Incomplete
        out = _loads(self.s[self.i : end + 1])
        self.i = end + 1
        return out


def _strip_preamble(text: str) -> str:
    """Drop a ``` fence or any prose before the surface object."""
    s = text.lstrip()
    if s.startswith("```"):
        nl = s.find("\n")
        s = s[nl + 1 :] if nl != -1 else ""
    start = s.find("{")
    return s[start:] if start != -1 else ""


def scan_partial(text: str) -> PartialSurface:
    """Read as much of a (possibly still-generating) surface as is complete.

    Never raises: a buffer that is not yet parseable simply yields an empty
    ``PartialSurface``, and the caller emits nothing this round.
    """
    out = PartialSurface()
    try:
        body = _strip_preamble(text)
        if not body:
            return out
        r = _Reader(body)
        r.take("{")
        while True:
            c = r.ws()
            if c == "}":
                out.complete = True
                return out
            if c == ",":
                r.i += 1
                continue
            _scan_entry(r, out)
    except _Incomplete:
        return out
    except Exception:  # noqa: BLE001 — a malformed stream is simply "nothing yet"
        return out


def _scan_entry(r: _Reader, out: PartialSurface) -> None:
    """Read one ``"key": value`` of the surface object into ``out``."""
    key = r.string()
    r.take(":")
    if key == "components":
        _scan_array_items(r, out.components)
        return
    if key == "dataModel":
        _scan_object_entries(r, out.data_model)
        return
    value = r.value()
    if not isinstance(value, str):
        return
    if key == "surfaceKind":
        out.surface_kind = value
    elif key == "root":
        out.root = value


def _scan_array_items(r: _Reader, sink: List[Dict[str, Any]]) -> None:
    """Append every COMPLETE element of an array, then re-raise on truncation."""
    r.take("[")
    while True:
        c = r.ws()
        if c == "]":
            r.i += 1
            return
        if c == ",":
            r.i += 1
            continue
        item = r.value()  # raises _Incomplete on a half-written element
        if isinstance(item, dict):
            sink.append(item)


def _scan_object_entries(r: _Reader, sink: Dict[str, Any]) -> None:
    """Record every COMPLETE key/value of an object, then re-raise on truncation."""
    r.take("{")
    while True:
        c = r.ws()
        if c == "}":
            r.i += 1
            return
        if c == ",":
            r.i += 1
            continue
        key = r.string()
        r.take(":")
        sink[key] = r.value()  # raises _Incomplete on a half-written value


# ── Message construction ────────────────────────────────────────────────────


def create_surface_msg(
    surface_id: str,
    *,
    surface_kind: str,
    root: str,
    components: Optional[List[Dict[str, Any]]] = None,
    data_model: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """A2UI ``createSurface``. ``surfaceKind``/``root`` are our dialect's fields —
    the protocol implies a root id of "root" and carries the container kind out of
    band, but our renderer reads both off the surface, so they ride along here."""
    payload: Dict[str, Any] = {
        "surfaceId": surface_id,
        "surfaceKind": surface_kind,
        "root": root,
    }
    if components:
        payload["components"] = components
    if data_model:
        payload["dataModel"] = data_model
    return {"version": A2UI_VERSION, "createSurface": payload}


def update_components_msg(
    surface_id: str, components: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """A2UI ``updateComponents`` — a batch added to the renderer's component map."""
    return {
        "version": A2UI_VERSION,
        "updateComponents": {"surfaceId": surface_id, "components": components},
    }


def update_data_model_msg(surface_id: str, path: str, value: Any) -> Dict[str, Any]:
    """A2UI ``updateDataModel`` — a JSON Pointer path and its new value."""
    return {
        "version": A2UI_VERSION,
        "updateDataModel": {"surfaceId": surface_id, "path": path, "value": value},
    }


def delete_surface_msg(surface_id: str) -> Dict[str, Any]:
    """A2UI ``deleteSurface`` — retract a surface the reader should not keep.

    Needed because streaming commits early: if composition then falls back to
    prose, or a late gate drops the surface, the half-drawn thing on screen has
    to go rather than sit there as a permanent artefact of an answer that was
    never delivered.
    """
    return {"version": A2UI_VERSION, "deleteSurface": {"surfaceId": surface_id}}


#: Message types that carry a WHOLE surface rather than a change to one.
_SNAPSHOT_KEYS = ("createSurface", "deleteSurface")


def is_snapshot(msg: Dict[str, Any]) -> bool:
    """Does this message stand on its own, without the ones before it?

    The distinction decides whether a message may be REPLAYED to a client that
    connects late, and it is not cosmetic: the instant shell is emitted at the
    very start of a run, but the browser cannot open its event stream until the
    POST that starts the run has returned the job id. The shell therefore always
    races the subscriber and, as a non-replayable message, always lost — the
    server shipped a deck frame at t=0 that nobody could receive.

    Snapshots replay, increments do not. A late joiner then gets the shell (or,
    later in the run, the committed final surface) and simply misses the
    intermediate batches it no longer needs.
    """
    return isinstance(msg, dict) and any(k in msg for k in _SNAPSHOT_KEYS)


def _pointer(key: str) -> str:
    """Escape a dataModel key into a JSON Pointer segment (RFC 6901)."""
    return "/" + key.replace("~", "~0").replace("/", "~1")


class ReplayedSurface(TypedDict):
    """The surface ``apply_messages`` rebuilds from a message list."""

    surfaceKind: object
    root: object
    components: List[Dict[str, object]]
    dataModel: Dict[str, object]


def _payload(value: object) -> Mapping[str, object]:
    """A message's payload; anything but an object reads as an empty one."""
    return value if isinstance(value, dict) else {}


def _components(value: object) -> List[Dict[str, object]]:
    """The component objects of a ``components`` list, in order."""
    if not isinstance(value, list):
        return []
    return [c for c in value if isinstance(c, dict)]


def _new_surface(m: Mapping[str, object]) -> ReplayedSurface:
    """The surface a ``createSurface`` message starts."""
    data_model = m.get("dataModel")
    return {
        "surfaceKind": m.get("surfaceKind"),
        "root": m.get("root"),
        "components": _components(m.get("components")),
        "dataModel": dict(data_model) if isinstance(data_model, dict) else {},
    }


def _merge_components(surface: ReplayedSurface, m: Mapping[str, object]) -> None:
    """Replace components by id and append the ones not seen yet."""
    by_id = {c.get("id"): i for i, c in enumerate(surface["components"])}
    for comp in _components(m.get("components")):
        idx = by_id.get(comp.get("id"))
        if idx is None:
            surface["components"].append(comp)
        else:
            surface["components"][idx] = comp


def _apply_data_model(surface: ReplayedSurface, m: Mapping[str, object]) -> None:
    """Set, replace or (with a None value) remove one dataModel entry."""
    path = str(m.get("path") or "/")
    value = m.get("value")
    if path == "/":
        surface["dataModel"] = dict(value) if isinstance(value, dict) else {}
        return
    key = path.lstrip("/").replace("~1", "/").replace("~0", "~")
    if value is None:
        surface["dataModel"].pop(key, None)
    else:
        surface["dataModel"][key] = value


def _apply_message(
    surface: Optional[ReplayedSurface], msg: Mapping[str, object]
) -> Optional[ReplayedSurface]:
    """The surface after one message."""
    if "createSurface" in msg:
        return _new_surface(_payload(msg["createSurface"]))
    if surface is None:
        return None  # a stray update before createSurface — the spec forbids it
    if "updateComponents" in msg:
        _merge_components(surface, _payload(msg["updateComponents"]))
    elif "deleteSurface" in msg:
        return None
    elif "updateDataModel" in msg:
        _apply_data_model(surface, _payload(msg["updateDataModel"]))
    return surface


def apply_messages(messages: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Replay a message list into a surface dict — the Python twin of the
    frontend reducer, and the basis of the round-trip test that keeps the two
    honest. Returns None if the stream never created a surface."""
    surface: Optional[ReplayedSurface] = None
    for msg in messages:
        if isinstance(msg, dict):
            surface = _apply_message(surface, msg)
    return dict(surface) if surface is not None else None


# ── The streamer ────────────────────────────────────────────────────────────

#: A sink for one A2UI message. Must never raise — the streamer calls it from the
#: composer's worker thread and a throw there would fail the run.
MessageSink = Callable[[Dict[str, Any]], None]


class SurfaceStreamer:
    """Turns a growing composer buffer into A2UI messages, emitting each piece once.

    The live composer calls ``feed_chunk(delta)`` for incremental parsing.
    ``feed(buffer)`` retains the stateless whole-buffer interface for callers
    that already have snapshots. Each instance uses one interface per revision.
    """

    #: Emit a full snapshot every N components.
    #:
    #: A run's event stream belongs to whichever session the reader is viewing,
    #: so switching away closes it and the increments generated meanwhile are
    #: never delivered. Only SNAPSHOTS are replayed on reconnect, so without
    #: these the reader would come back to the shell and wait for the final
    #: commit to repair it. A periodic checkpoint bounds that loss: a
    #: reconnecting client catches up to within this many components.
    CHECKPOINT_EVERY = 12

    def __init__(
        self,
        surface_id: str,
        sink: MessageSink,
        *,
        revision: int = 0,
        checkpoint_every: Optional[int] = None,
    ) -> None:
        self.surface_id = surface_id
        self.revision = revision
        self._sink = sink
        self._parser = IncrementalSurfaceParser()
        self._gate_checked = 0
        self._created = False
        self._sent_components = 0
        self._sent_keys: set = set()
        self._held: List[Dict[str, Any]] = []
        self._gate_open = False
        self._checkpoint_every = (
            self.CHECKPOINT_EVERY if checkpoint_every is None else checkpoint_every
        )
        self._last_checkpoint = 0
        self.messages: List[Dict[str, Any]] = []  # everything emitted, for tests

    # -- gating -------------------------------------------------------------
    def _gate_allows(self, part: PartialSurface) -> bool:
        """Dashboard/document surfaces must prove they carry a data component
        before ANY of their messages ship.

        Without this, streaming would contradict the prose gate: we would paint a
        dashboard live and then discover at the end that it holds nothing but
        Text, which ``compose_surface`` drops as prose-only. The reader would have
        watched a surface build and then seen it retracted — strictly worse than
        the wait. So those two kinds buffer until a real deliverable shows up, and
        the explicitly-requested kinds (presentation/quiz/mindmap/flashcards/map)
        stream from the first component, which is where the latency actually hurts.
        """
        if self._gate_open:
            return True
        if part.surface_kind is None:
            # Not known yet. Hold — an unknown kind must not be treated as an
            # ungated one, or every surface streams its first components before
            # we have any idea whether it is allowed to.
            return False
        if part.surface_kind not in GATED_SURFACE_KINDS:
            self._gate_open = True
            return True
        for comp in part.components[self._gate_checked :]:
            if (comp.get("component") or comp.get("type")) in DATA_COMPONENTS:
                self._gate_open = True
                return True
        self._gate_checked = len(part.components)
        return False

    def _emit(self, msg: Dict[str, Any]) -> None:
        self.messages.append(msg)
        if not self._gate_open:
            self._held.append(msg)
            return
        if self._held:
            held, self._held = self._held, []
            for m in held:
                self._deliver(m)
        self._deliver(msg)

    def _deliver(self, msg: Dict[str, Any]) -> None:
        # A broken sink (a client that has gone away) must not fail the run.
        with contextlib.suppress(Exception):
            self._sink(msg)

    # -- the pass ------------------------------------------------------------
    def feed(self, buffer: str) -> int:
        """Emit whatever became complete. Returns the number of messages emitted."""
        return self._feed_part(scan_partial(buffer))

    def feed_chunk(self, chunk: str) -> int:
        """Consume only newly received characters on the live composer path."""
        part = self._parser.feed(chunk)
        # Before creation all completed keys must remain eligible for delivery.
        keys = self._parser.new_keys if self._created else None
        return self._feed_part(part, keys)

    def _feed_part(self, part: PartialSurface, keys: Optional[List[str]] = None) -> int:
        before = len(self.messages)
        try:
            # Check the gate FIRST so a surface that is allowed to stream never
            # spends a round in the hold buffer.
            self._gate_allows(part)
            if not self._created:
                # Nothing can ship before surfaceKind and root are known: the
                # renderer needs a container and an entry point, and the protocol
                # requires createSurface to precede every other message.
                if not (part.surface_kind and part.root):
                    return 0
                self._created = True
                self._emit(
                    create_surface_msg(
                        self.surface_id,
                        surface_kind=part.surface_kind,
                        root=part.root,
                    )
                )
            new = part.components[self._sent_components :]
            if new:
                self._sent_components = len(part.components)
                self._emit(update_components_msg(self.surface_id, new))
            for key in part.data_model if keys is None else keys:
                value = part.data_model[key]
                if key not in self._sent_keys:
                    self._sent_keys.add(key)
                    self._emit(
                        update_data_model_msg(self.surface_id, _pointer(key), value)
                    )
            # Re-check: the components just parsed may be what opens the gate, and
            # everything held so far should ship the moment it does.
            if self._gate_allows(part) and self._held:
                self._emit_held()
            self._maybe_checkpoint(part)
        except Exception:  # noqa: BLE001 — streaming is best-effort, always
            return 0
        return len(self.messages) - before

    def _maybe_checkpoint(self, part: PartialSurface) -> None:
        """Leave a catch-up point a reconnecting client can land on."""
        if not self._checkpoint_every or not part.surface_kind or not part.root:
            return
        if self._sent_components - self._last_checkpoint < self._checkpoint_every:
            return
        self._last_checkpoint = self._sent_components
        self._emit(
            create_surface_msg(
                self.surface_id,
                surface_kind=part.surface_kind,
                root=part.root,
                components=list(part.components),
                data_model=dict(part.data_model),
            )
        )

    def _emit_held(self) -> None:
        held, self._held = self._held, []
        for m in held:
            self._deliver(m)

    def abandon(self) -> None:
        """Drop anything still held. Used when the gate never opened — a
        dashboard that turned out to be prose-only never reaches the reader."""
        self._held = []


# ── Instant shell ───────────────────────────────────────────────────────────
# The skeleton above is derived from the outline pre-pass, which cannot run until
# the agent has written its answer — measured 13.4s for the prose plus 8.7s for
# the outline, so the deck's real titles are 22 seconds away no matter how well
# the composer streams. The shell below needs NO model at all: the moment the
# request is recognised as a presentation we already know a deck is coming, and
# roughly how big, so the frame can be on screen immediately and be replaced by
# the real thing when it arrives.

#: Leading imperatives a deck request opens with, stripped to leave the subject.
_REQUEST_PREFIX = re.compile(
    r"^\s*(?:please\s+)?"
    r"(?:can\s+you\s+|could\s+you\s+|i\s+(?:want|need)\s+(?:you\s+to\s+)?)?"
    r"(?:create|make|build|generate|draft|prepare|design|draw|show|write"
    r"|produce|compose|put\s+together|give\s+me|do)\s+"
    r"(?:me\s+)?(?:a|an|the)?\s*"
    r"(?:\w+[- ])?"  # an adjective: "short deck", "10-slide deck"
    # Every deliverable that gets a shell, not just decks — a quiz request whose
    # noun is not stripped titles itself "Make Me a Quiz About SQL Joins".
    r"(?:presentation|deck|slide\s*deck|slides|slideshow|powerpoint|pitch"
    r"|quiz|quizzes|flash\s*cards?|flashcards|mind\s*map|mindmap|map"
    r"|kanban(?:\s+board)?|sprint\s+board|task\s+board|project\s+board"
    r"|album|gallery|dashboard|report|forecast|network\s+graph|graph"
    r"|diagram|flow\s*chart|timeline|roadmap)\s*"
    r"(?:on|about|for|covering|regarding|explaining|of)?\s*",
    re.IGNORECASE,
)

#: Words a title keeps lowercase unless they lead it.
_TITLE_MINOR = frozenset(
    {
        "a",
        "an",
        "the",
        "and",
        "or",
        "but",
        "for",
        "of",
        "on",
        "in",
        "to",
        "with",
        "at",
        "by",
        "from",
        "as",
        "vs",
        "via",
    }
)

#: Tokens that are acronyms, not words — "how llm works" should not title-case
#: into "How Llm Works".
_TITLE_ACRONYMS = frozenset(
    {
        "llm",
        "llms",
        "ai",
        "ml",
        "api",
        "apis",
        "kpi",
        "kpis",
        "roi",
        "sql",
        "etl",
        "ui",
        "ux",
        "gpu",
        "cpu",
        "saas",
        "b2b",
        "b2c",
        "crm",
        "erp",
        "rag",
        "mcp",
        "aws",
        "gcp",
        "hr",
        "it",
        "seo",
        "faq",
        "pdf",
        "csv",
        "json",
        "sdk",
    }
)


#: The chat path hands the composer a TASK DESCRIPTION, not the bare message —
#: "Respond directly and helpfully…\n\nUSER REQUEST …:\n<the actual request>\n\n
#: Expected output: …". A title derived from that envelope is the boilerplate,
#: not the subject, which is how the instant shell shipped with a blank title.
_USER_REQUEST_BLOCK = re.compile(
    r"USER REQUEST[^\n:]*:\s*\n(.+?)(?:\n\s*\n|\Z)", re.IGNORECASE | re.DOTALL
)


def unwrap_request(query: str) -> str:
    """The user's own words, from whatever envelope the caller happens to hold."""
    if not query:
        return ""
    found = _USER_REQUEST_BLOCK.search(query)
    return (found.group(1) if found else query).strip()


def title_from_request(query: str) -> str:
    """Best-effort deck title from the user's words alone — no model involved.

    Provisional by design: it is replaced by the outline's real title a few
    seconds later. It exists so the instant shell shows something true rather
    than a blank stage.
    """
    try:
        subject = _REQUEST_PREFIX.sub("", unwrap_request(query), count=1)
        # Trailing-deliverable phrasing: "gather X and show them on the map" —
        # the deliverable clause is presentation, not subject. Strip it, then
        # the leading gather-verb, leaving the actual topic ("X").
        subject = re.sub(
            r"[,;]?\s*(?:and\s+)?(?:show|display|plot|put|draw|visualize|render)"
            r"\s+(?:them|it|these|those|everything|all)?\s*"
            r"(?:on|in|as)\s+(?:a|an|the)?\s*\w+\s*[.!?]?\s*$",
            "",
            subject,
            flags=re.IGNORECASE,
        )
        subject = re.sub(
            r"^\s*(?:please\s+)?(?:gather|collect|find|list|research|get|fetch"
            r"|look\s+up|compile)\s+(?:me\s+)?(?:all\s+)?(?:the\s+)?",
            "",
            subject,
            count=1,
            flags=re.IGNORECASE,
        )
        subject = subject.strip().strip(".!?,;:").strip()
        if not subject or len(subject) > 120:
            return ""
        words = subject.split()
        out = []
        for i, w in enumerate(words):
            low = w.lower()
            if low in _TITLE_ACRONYMS:
                out.append(low.upper())
            elif i and low in _TITLE_MINOR:
                out.append(low)
            elif w.isupper() and len(w) > 1:
                out.append(w)  # already an acronym the user typed
            else:
                out.append(low[:1].upper() + low[1:])
        return " ".join(out)
    except Exception:  # noqa: BLE001
        return ""


#: Deliverable -> the surfaceKind it renders on, for the kinds that OWN a canvas.
#:
#: These are exactly the kinds the prose gate never drops (see
#: ``GATED_SURFACE_KINDS``), and that is the whole criterion. Asking for a quiz
#: or a deck or a mindmap tells us a surface of that shape is coming, so a frame
#: for it is a promise we can keep. A dashboard or a report is the opposite: it
#: renders on ``dashboard``/``document``, which get dropped back to plain text
#: when the answer turns out to carry no data — so a frame there would be shown
#: and then taken away, which is worse than never showing one.
SHELLABLE_KINDS = {
    # ONLY the kinds that own a canvas. The request alone settles the shape, the
    # prose gate can never drop them, so their frame is a promise that is always
    # kept.
    "quiz": "quiz",
    "flashcards": "flashcards",
    "mindmap": "mindmap",
    "map": "map",
    # NOTE: dashboard/document kinds (kanban, album, graph, sequence, dashboard,
    # forecast, report, genie) are deliberately NOT shelled. Their surface CAN be
    # dropped back to prose, so a shell for them gets shown and then retracted —
    # and because ``infer_deliverable`` matches keywords as substrings, a message
    # that merely MENTIONS a tool ("use genie to get this data") would flash a
    # phantom document frame. A frame that isn't certain is worse than no frame,
    # so these wait for the composed surface (matching ``shell_kind``'s contract).
}

#: Shells that may still be taken back. Identical to the gated kinds — named
#: separately because the client reads it as "keep the prose flowing", which is a
#: different question from "may this surface be dropped".
RETRACTABLE_SHELL_KINDS = GATED_SURFACE_KINDS


def shell_from_request(
    query: str,
    *,
    kind: str,
    variant: str = "",
) -> Optional[Dict[str, Any]]:
    """A surface frame with no content, buildable the instant a request arrives.

    Costs nothing — no LLM call, no answer — so it can ship before the agent has
    written a word. The frame is ONE placeholder component filling its canvas —
    a quiz, a card stack, a mindmap, a map — replaced by the real surface when
    composition lands. (Decks are no longer an A2UI deliverable — presentations
    render on the chat HTML path.)
    """
    try:
        title = title_from_request(query)
        return {
            "surfaceKind": kind,
            "root": "shell",
            "components": [
                {
                    "id": "shell",
                    "component": "Skeleton",
                    # The DELIVERABLE, not the canvas: "kanban" and "album"
                    # both live on a dashboard, and a frame shaped like a
                    # generic dashboard tells the reader nothing about which
                    # of the two is coming.
                    "variant": variant or kind,
                    "title": title or None,
                    "pending": True,
                }
            ],
            "dataModel": {},
        }
    except Exception:  # noqa: BLE001
        return None


def surface_to_messages(
    surface: Dict[str, Any], surface_id: str
) -> List[Dict[str, Any]]:
    """Express a whole surface as a single ``createSurface`` — used to ship the
    skeleton, and to replace a streamed revision with the authoritative one."""
    return [
        create_surface_msg(
            surface_id,
            surface_kind=str(surface.get("surfaceKind") or "document"),
            root=str(surface.get("root") or ""),
            components=list(surface.get("components") or []),
            data_model=dict(surface.get("dataModel") or {}),
        )
    ]
