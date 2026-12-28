"""The flow class's own setup: its state model, its persistence, its base members.

Everything here is decided once per flow, before any crew method exists, and
none of it depends on which crews the flow holds. It was the first hundred lines
of ``FlowBuilder._create_dynamic_flow``.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Callable, Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.conversation.state_model import (
    DictLikeState,
    build_state_model,
)
from src.services.flow_builder.conversation.turn import (
    ConversationState,
    is_conversational,
)
from src.services.flow_builder.runtime import Flow as CrewAIFlow

logger = LoggerManager.get_instance().flow

#: A flow's stored configuration, read-only here.
ConfigView = Mapping[str, object]


def config_section(flow_config: Optional[ConfigView], key: str) -> dict[str, object]:
    """One section of the config as a dict; a missing or null one is empty.

    ``or {}`` rather than a default: a stored config can carry an explicit
    ``"state": null``, and ``.get("state", {})`` returns that null.
    """
    value = flow_config.get(key) if flow_config else None
    return value if isinstance(value, dict) else {}


def config_records(
    flow_config: Optional[ConfigView], key: str
) -> list[dict[str, object]]:
    """One list section of the config (nodes, edges, listeners), dicts only."""
    value = flow_config.get(key) if flow_config else None
    if not isinstance(value, list):
        return []
    return [entry for entry in value if isinstance(entry, dict)]


def record(value: object) -> dict[str, object]:
    """A nested config object (an edge's ``data``, its ``hitl``) as a dict."""
    return value if isinstance(value, dict) else {}


@dataclass(frozen=True)
class FlowClassSettings:
    """What the flow class is built with, read once from the config."""

    state_enabled: bool
    state_type: object
    initial_values: object
    state_class: Optional[type[DictLikeState]]
    persistence_enabled: bool
    persistence_level: object


def flow_class_settings(flow_config: Optional[ConfigView]) -> FlowClassSettings:
    """Read the state and persistence sections into one settings object."""
    state_config = config_section(flow_config, "state")
    persistence_config = config_section(flow_config, "persistence")

    state_enabled = bool(state_config.get("enabled", False))
    state_type = state_config.get("type", "unstructured")
    state_model = state_config.get("model")

    # A declared state schema becomes the flow's actual state class. Until it
    # did, `state_model` was read and passed nowhere, so `Flow`'s typed state
    # support was unreachable and every flow ran on a bare dict, which accepts
    # any key: a misspelled input landed in state, the condition reading the
    # correct name saw nothing, and the flow branched as though the value had
    # never been given. `_merge_inputs` raises on an unknown field for a typed
    # state; this is what lets that raise fire.
    #
    # Falls back to the dict when there is no usable schema, which is every
    # flow authored so far.
    #
    # A conversational flow starts from ConversationState, which brings the
    # turn contract (`messages` with an append reducer, `last_user_message`,
    # `last_intent`, `session_ready`) that a multi-turn thread needs and no flow
    # author should have to redeclare. Its own channels are added on top.
    conversational = is_conversational(state_config)
    state_base = ConversationState if conversational else DictLikeState
    # `conversational` implies state: asking for a turn contract and then
    # running on an untyped dict would give the flow nowhere to keep the
    # conversation.
    state_class = (
        build_state_model(state_model, base=state_base)
        if (state_enabled or conversational)
        else None
    )
    if state_class is not None:
        logger.info(
            "Typed flow state: %s (declared type: %s)",
            sorted(state_class.model_fields),
            state_type,
        )
    elif state_enabled and state_model:
        logger.info("State schema present but not usable; running on a dict state")

    settings = FlowClassSettings(
        state_enabled=state_enabled,
        state_type=state_type,
        initial_values=state_config.get("initialValues", {}),
        state_class=state_class,
        persistence_enabled=bool(persistence_config.get("enabled", False)),
        persistence_level=persistence_config.get("level", "none"),
    )
    logger.info("State enabled: %s, type: %s", state_enabled, state_type)
    logger.info(
        "Persistence enabled: %s, level: %s",
        settings.persistence_enabled,
        settings.persistence_level,
    )
    return settings


def _init_method(settings: FlowClassSettings) -> Callable[..., None]:
    """The flow's ``__init__``.

    It must accept ``**kwargs``: ``@persist`` passes a ``persistence`` keyword.
    """
    initial_values = settings.initial_values
    if settings.state_enabled:

        def __init__(self: CrewAIFlow[object], **kwargs: object) -> None:
            super(type(self), self).__init__(**kwargs)
            if initial_values:
                self.state.update(initial_values)

    else:

        def __init__(self: CrewAIFlow[object], **kwargs: object) -> None:
            super(type(self), self).__init__(**kwargs)

    return __init__


def base_class_members(
    settings: FlowClassSettings,
    flow_config: Optional[ConfigView],
    method_crews: dict[str, str],
    crew_identities: dict[str, Optional[str]],
) -> dict[str, object]:
    """The members every flow class has before any crew method is added.

    The methods are collected FIRST and the class created WITH them: the flow
    metaclass reads the ``start``/``listen`` tags while the class is created,
    and a method added with ``setattr`` afterwards is never registered.
    """
    members: dict[str, object] = {"__init__": _init_method(settings)}
    # The flow carries its own config, so a generated method can ask what the
    # GRAPH looks like: which crews are terminal, whether this flow holds a
    # conversation. A closure cannot know that; it sees one crew.
    members["_kasal_flow_config"] = flow_config
    # method name -> crew name. A goal is chosen by CREW name (that is what a
    # person asks for); the runtime narrows by METHOD name (that is what it
    # executes). This is the only place both are known.
    members["_kasal_method_crews"] = method_crews
    # crew -> content hash, taken from the SAME runtime task objects the resume
    # path hashes. An outcome then names a crew AND what that crew was, so a
    # stored answer is replayed only while the crew is unchanged.
    members["_kasal_crew_identities"] = crew_identities
    # `Flow._build_initial_state` reads this off the class. Set it only when a
    # schema compiled: leaving it None is what keeps the dict behaviour.
    if settings.state_class is not None:
        members["initial_state"] = settings.state_class
    return members


def with_persistence(flow_class: type, group_id: Optional[str]) -> type:
    """Persist the flow's state in Kasal's own database.

    SQLite in dev, Lakebase/Postgres in prod, instead of the runtime's default
    stray SQLite file, so checkpoints survive restarts and the app can query
    them. The group is stamped on every checkpoint row the run writes; it was
    available here all along and simply never passed, which is why
    ``flow_states`` was the one table in the checkpoint path with no tenant
    column to filter on.

    There is no fallback. This used to fall back to the runtime's default
    SQLite file when anything here raised, which is exactly the untenanted
    store the paragraph above exists to avoid, and nothing here can raise: both
    imports are first-party and the decorator only tags the class.
    """
    # Imported here, not at module level, so a test can patch
    # ``runtime.persist`` and have the build pick the patch up.
    from src.services.flow_builder.kasal_flow_persistence import (
        KasalFlowPersistence,
    )
    from src.services.flow_builder.runtime import persist

    persisted: type = persist(persistence=KasalFlowPersistence(group_id=group_id))(
        flow_class
    )
    logger.info(
        "✅ Applied @persist decorator (Kasal DB-backed flow state persistence)"
    )
    return persisted
