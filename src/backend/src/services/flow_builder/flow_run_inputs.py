"""What a flow run passes into its state, and the state block it declares.

A run's inputs carry the user's values, and — for a conversational flow — the
turn's user line; a HITL resume adds the human's decision, and the checkpoint
lineage goes in as ``id``. ``BackendFlow`` reads its config through these.
"""

from collections.abc import Mapping
from typing import Optional

from src.services.flow_builder.conversation.interrupt import (
    APPROVAL_CONFIG_KEY,
    interrupt_inputs,
)
from src.services.flow_builder.conversation.thread import thread_state_uuid
from src.services.flow_builder.conversation.turn import is_conversational, turn_inputs

#: A run's config, or a flow's stored data: read-only here.
ConfigView = Mapping[str, object]

#: Keys the UI puts in a run's ``inputs`` that describe the RUN, not the flow's
#: state. They travel in the same dict as the user's actual inputs, and on an
#: untyped dict state they simply became stray keys nobody read.
#:
#: A TYPED state refuses a key it has no channel for — which is the behaviour
#: that makes a misspelled input visible — so these have to be filtered at the
#: boundary or every conversational flow fails its kickoff with
#: ``Flow state has no channel(s) ['flow_id', 'run_name']``. They are metadata
#: about the request, and a flow's state is not where a request's metadata
#: belongs.
RUN_METADATA_INPUTS = frozenset({"flow_id", "run_name", "execution_id", "job_id"})


def _flow_configs(
    flow_data: Optional[ConfigView], config: Optional[ConfigView]
) -> list[dict[str, object]]:
    """The ``flow_config`` of the stored flow, then of the run's config (dicts only)."""
    found: list[dict[str, object]] = []
    for source in (flow_data or {}, config or {}):
        flow_config = source.get("flow_config")
        if isinstance(flow_config, dict):
            found.append(flow_config)
    return found


def state_config_source(
    flow_data: Optional[ConfigView], config: Optional[ConfigView]
) -> dict[str, object]:
    """The flow's whole config, from wherever this run carries it."""
    return next((fc for fc in _flow_configs(flow_data, config) if fc), {})


def state_config(
    flow_data: Optional[ConfigView], config: Optional[ConfigView]
) -> dict[str, object]:
    """The flow's declared state block, from wherever this run carries it.

    Both places, because both happen: a SAVED flow's config arrives on
    ``_flow_data`` via ``load_flow``, while an unsaved one runs straight
    from ``_config``. Reading only one of them would make a conversational
    flow behave differently depending on whether it had been saved.
    """
    for flow_config in _flow_configs(flow_data, config):
        state = flow_config.get("state")
        if isinstance(state, dict) and state:
            return state
    return {}


def _text(value: object) -> Optional[str]:
    """A config value as text; a missing or empty one is ``None``."""
    return str(value) if value else None


def thread_id(config: ConfigView) -> object:
    """The checkpoint lineage this run belongs to, if any.

    An explicit resume wins: the caller named a lineage and must get that
    one. Otherwise the lineage is DERIVED from the conversation and the
    flow, so a second message in the same chat session continues the first
    instead of starting over. No session means no thread, which is how every
    flow runs today.
    """
    explicit = config.get("resume_from_flow_uuid")
    if explicit:
        return explicit
    return thread_state_uuid(
        _text(config.get("session_id")),
        _text(config.get("flow_id")),
        _text(config.get("group_id")),
    )


def kickoff_inputs(
    config: ConfigView, flow_data: Optional[ConfigView]
) -> dict[str, object]:
    """What this run passes into flow state.

    The user's inputs, the lineage id, and — for a conversational flow —
    this turn's user line.

    Inputs AND id, not either: the two call sites used to pass
    ``{"id": resume_uuid}`` when resuming and nothing otherwise, so a
    resumed run silently dropped every input and a normal run had no way to
    send one at all. ``id`` wins on a collision — it addresses the
    checkpoint, and a flow whose own variable is called ``id`` must not be
    able to redirect a restore.

    The turn writes go through the same inputs path on purpose. That path
    already merges through each channel's reducer, so the user line APPENDS
    to the history restored a moment earlier; a separate write would have to
    re-implement merging and would eventually disagree with it.
    """
    inputs = config.get("inputs")
    merged: dict[str, object] = {
        key: value
        for key, value in (inputs if isinstance(inputs, Mapping) else {}).items()
        if key not in RUN_METADATA_INPUTS
    }
    declared = state_config(flow_data, config)

    if is_conversational(declared):
        user_message = config.get("user_message") or merged.pop("user_message", None)
        intent = config.get("intent")
        merged.update(
            turn_inputs(
                user_message if isinstance(user_message, str) else None,
                intent=intent if isinstance(intent, str) else None,
            )
        )

    # A human's decision from a HITL gate, when this run is the resume of one
    # and the flow declared somewhere to put it. Same path as everything
    # else, so it merges through its channel's reducer.
    decision = config.get(APPROVAL_CONFIG_KEY)
    merged.update(
        interrupt_inputs(declared, decision if isinstance(decision, dict) else None)
    )

    lineage = thread_id(config)
    if lineage:
        merged["id"] = lineage
    return merged
