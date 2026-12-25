"""The renderable surface of one chat turn: HTML-owned, or an A2UI surface.

Split out of ``chat/service.py`` (over the file-size limit) as one seam: the
decision made before kickoff (does the HTML renderer own this turn? ship the
instant deck shell?) and the composition after the answer.

The surface is composed with the SAME shared composer the exported app uses
(src.services.a2ui), run post-answer so the local model only has to answer in
prose, not also emit UI JSON inline. Persisted as a {text, a2ui} envelope; the
chat renders the surface inline by default. Never blocks completion (returns the
plain answer on any issue).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
from typing import Dict

from src.services.chat.run_stream import ChatRunStream
from src.services.chat.run_tracing import ChatRunTracer
from src.services.chat.turn_setup import ChatTurn

# These lines were written in chat/service.py and still log under its name.
logger = logging.getLogger("src.services.chat.service")


def slide_payload(turn: ChatTurn, answer: str) -> Dict[str, object]:
    """The result of a slide-edit turn: exactly one complete slide, or an error."""
    from src.services.decks.slide_refine import first_slide_section

    section = first_slide_section(answer, require_single=True)
    if not section:
        raise ValueError(
            "The slide-edit agent did not return exactly one complete slide. "
            "Check its execution trace for details."
        )
    return {
        "section": section,
        "model": getattr(turn.config, "model", None),
    }


class TurnSurface:
    """What the turn renders as, decided before kickoff and composed after it."""

    def __init__(
        self, turn: ChatTurn, tracer: ChatRunTracer, stream: ChatRunStream
    ) -> None:
        self._turn = turn
        self._tracer = tracer
        self._stream = stream
        self.html_owned = False
        self.shell_shipped = False

    async def open(self) -> None:
        """Before kickoff: who owns the deliverable, and the instant deck shell."""
        from src.services.a2ui.compose import html_owned_intent

        turn = self._turn
        # Diagram/slides/presentation are owned by the HTML renderer
        # (self-contained ```html in chat), so A2UI must not compose or
        # ship a shell for these requests.
        self.html_owned = turn.slide_edit or html_owned_intent(turn.prompt)
        if self.html_owned:
            # Make the hand-off VISIBLE in the run's trace: without this
            # event a deck turn shows one opaque llm_call and nothing
            # else, and "why did A2UI not fire?" has no answer in the UI.
            with contextlib.suppress(Exception):
                self._tracer.schedule(
                    self._tracer.base(
                        "html_intent",
                        {
                            "owner": "html_renderer",
                            "note": (
                                "diagram/slides intent — the answer renders "
                                "as self-contained HTML; A2UI composition, "
                                "shell is disabled for "
                                "this turn"
                            ),
                        },
                        "html_renderer",
                    )
                )
        if not self.html_owned:
            self.shell_shipped = await self._stream.ship_instant_shell(
                turn.prompt, turn.group_id
            )

    async def compose(
        self, answer: str, budget_exhausted: bool, result_payload: object
    ) -> object:
        """After the answer: the {text, a2ui} envelope, or ``result_payload`` as is."""
        # Diagram/slides/presentation are rendered from the agent's own
        # ```html block — skip A2UI composition entirely for them. (The
        # plain answer is kept.)
        if self.html_owned or budget_exhausted:
            self._html_rendered(answer)
            return result_payload
        turn = self._turn
        try:
            surface = await self._compose_surface(answer)
            if surface:
                result_payload = {"text": answer, "a2ui": surface}
                turn.log(
                    f"Composed A2UI surface: {surface.get('surfaceKind', 'conversation')}"
                )
        except asyncio.TimeoutError:
            logger.warning(
                "[light_agent] a2ui compose timed out for %s; "
                "completing with plain answer",
                turn.execution_id,
            )
            turn.log("UI compose timed out — returning plain answer")
        except Exception as a2ui_err:  # noqa: BLE001
            # Never break the run — but never hide the reason either. A
            # mindmap request that silently came back as prose cost a day
            # of guessing because this was a DEBUG line.
            logger.warning(
                "[light_agent] a2ui compose failed for %s; "
                "completing with plain answer: %s",
                turn.execution_id,
                a2ui_err,
                exc_info=True,
            )
            turn.log(f"UI compose failed — returning plain answer: {a2ui_err}")
            with contextlib.suppress(Exception):
                self._tracer.schedule(
                    self._tracer.base(
                        "a2ui_surface",
                        {"outcome": "compose_error", "reason": str(a2ui_err)[:300]},
                        "a2ui",
                    )
                )
        return result_payload

    async def _compose_surface(self, answer: str) -> Dict[str, object] | None:
        from src.services.a2ui.runner import (
            SurfaceRequest,
            SurfaceScope,
            compose_surface,
            compose_timeout,
        )

        turn = self._turn
        # Bounded: this is an auxiliary LLM call for the UI surface. If it
        # hangs it must NOT block the terminal status — the prose answer has
        # already streamed, so on timeout we complete with the plain answer.
        return await asyncio.wait_for(
            compose_surface(
                answer,
                request=SurfaceRequest(
                    query=turn.prompt,
                    purpose=str(
                        turn.agent_spec.get("goal") or turn.agent_spec.get("role") or ""
                    ),
                    model=getattr(turn.config, "model", None),
                    scope=SurfaceScope(
                        turn.group_id, turn.execution_id, turn.group_context
                    ),
                    on_delta=self._stream.on_a2ui_delta,
                    shell_shipped=self.shell_shipped,
                ),
            ),
            # The model needs headroom to emit a full surface as valid
            # JSON; 30s and then 60s
            # were too tight and silently dropped to plain text. Reasoning
            # models (Kimi K2.7) spend a long thinking pass before the JSON:
            # measured ~25-45s for the outline call + ~140s for the deck, so
            # 60s timed out EVERY presentation. The prose answer has already
            # streamed, so a generous bound only delays the surface, never the
            # text. Still bounded so a hung compose can't wedge the terminal
            # status; tune in Output design → Advanced.
            timeout=await compose_timeout(turn.group_id),
        )

    def _html_rendered(self, answer: str) -> None:
        self._turn.log("Diagram/slides/presentation — rendered as HTML; A2UI skipped")
        with contextlib.suppress(Exception):
            _m = re.search(r"```(?:html|svg)\s*(.*?)```", str(answer or ""), re.S)
            _html_body = _m.group(1) if _m else ""
            _slides = len(
                re.findall(
                    r"<section\b[^>]*\bclass\s*=\s*[\"'][^\"']*\bslide\b",
                    _html_body,
                    re.I,
                )
            )
            self._tracer.schedule(
                self._tracer.base(
                    "html_surface",
                    {
                        "rendered": bool(_html_body),
                        "deck": _slides > 0,
                        "slides": _slides,
                        "bytes": len(_html_body),
                    },
                    "html_renderer",
                )
            )
