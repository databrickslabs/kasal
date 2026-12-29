"""What a caller hands ``compose_surface``: the request, and whose run it is.

The chat path and the crew and flow runners build these;
``runner.compose_surface`` takes them. They live apart from the runner so
a caller's types do not drag the composition machinery in with them.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from src.services.a2ui.stream_bridge import DeltaSink

if TYPE_CHECKING:
    from src.utils.user_context import GroupContext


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
