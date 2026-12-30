"""What a listener crew receives from the crews before it.

Two channels, both written by the listener before its crew runs:

- The task descriptions get the previous outputs as text (``handoff_context``),
  except a long one the task's own tool already holds.
- The tools' ``_default_config`` get the JSON payloads of the crews upstream: a
  Pipeline Config Generator answer becomes the UC Metric View Generator's
  ``config_json`` and ``measures_json``; a generator answer with ``yaml`` becomes
  a deployer's ``ucmv_output``; visual mappings and report references go to the
  inputs of the same name (``handoff_json.keyed_handoff``). In a flow A -> B -> C,
  crew C can need A's payload, so every parseable output in the flow state is a
  candidate, not only the immediate predecessor's.

A value is only filled when it is empty: a config given by hand is never
replaced.
"""

import json
from collections.abc import Sequence
from typing import Optional

from src.core.logger import LoggerManager
from src.services.flow_builder.modules.flow_crew_run import flow_state
from src.services.flow_builder.modules.handoff_json import (
    PIPELINE_CONFIG_KEYS,
    UCMV_HANDOFF_KEYS,
    extract_first_json_object,
    handoff_config,
    keyed_handoff,
    keyed_input,
    ucmv_output_payload,
    wants_ucmv_output,
)

logger = LoggerManager.get_instance().flow

#: The keys that mark a Pipeline Config Generator answer meant for UCMV.
_UCMV_WRAPPER_KEYS = ("proposed_config", "measures_json", "mquery_json")

JsonObject = dict[str, object]


def _serializable(result: object) -> object:
    raw = getattr(result, "raw", None)
    if raw:
        return raw
    return str(result) if result is not None else None


def store_previous_outputs(flow: object, results: Sequence[object]) -> None:
    """Each output the listener received, as ``previous_output_<i>`` (the first
    also as ``previous_output``). Serialized first: the state is JSON-serialized
    after the method runs, and a CrewOutput is not JSON-serializable."""
    if not results:
        logger.info("📭 No previous outputs received")
        return
    logger.info("📥 RECEIVED %d PREVIOUS OUTPUT(S):", len(results))
    state = flow_state(flow)
    for i, result in enumerate(results):
        logger.info("  Output %d: %s...", i, str(result)[:200])
        if state is None:
            continue
        value = _serializable(result)
        state[f"previous_output_{i}"] = value
        if i == 0:
            state["previous_output"] = value


# ---------------------------------------------------------------------------
# The outputs to hand over
# ---------------------------------------------------------------------------


def _latest_listener_output(state: dict[object, object]) -> Optional[tuple[int, str]]:
    """The output of the highest-numbered ``listener_<n>`` that has one."""
    latest: Optional[tuple[int, str]] = None
    for key, value in state.items():
        if not (isinstance(key, str) and key.startswith("listener_") and value):
            continue
        index = key.removeprefix("listener_")
        if index.isdigit() and (latest is None or int(index) > latest[0]):
            latest = (int(index), str(value))
    return latest


def injection_source(flow: object, previous_output: Optional[str]) -> Optional[str]:
    """The predecessor output to inject: the results this listener received, or
    the latest ``listener_<n>`` in state when that is newer.

    Results passed on through a HITL gate can be an earlier crew's. The state one
    is preferred when it differs and carries UCMV data (a ``yaml`` key) or is
    longer.
    """
    state = getattr(flow, "state", None)
    if not isinstance(state, dict):
        return previous_output
    latest = _latest_listener_output(state)
    if not latest or not latest[1]:
        return previous_output
    index, candidate = latest
    head = candidate[:500]
    has_yaml = '"yaml"' in head or "'yaml'" in head
    if candidate != previous_output and (
        has_yaml or len(candidate) > len(previous_output or "")
    ):
        logger.info(
            "📥 Using flow state listener_%d output (%d chars, has_yaml=%s) "
            "instead of results (%d chars)",
            index,
            len(candidate),
            has_yaml,
            len(previous_output or ""),
        )
        return candidate
    return previous_output


def chain_outputs(
    flow: object, source: Optional[str]
) -> tuple[list[JsonObject], list[str]]:
    """Every parseable JSON object in the chain, with where each came from: the
    immediate predecessor first, then the flow state's values by key."""
    outputs: list[JsonObject] = []
    sources: list[str] = []
    if source:
        parsed = extract_first_json_object(source)
        if parsed:
            outputs.append(parsed)
            sources.append(f"immediate predecessor ({len(source):,} chars)")
    state = getattr(flow, "state", None)
    if isinstance(state, dict):
        stored = [
            (key, value)
            for key, value in state.items()
            if isinstance(key, str) and value and not key.startswith("_")
        ]
        for key, value in sorted(stored, key=lambda item: item[0]):
            parsed = extract_first_json_object(
                value if isinstance(value, str) else str(value)
            )
            if parsed and parsed not in outputs:
                outputs.append(parsed)
                sources.append(f"state[{key}]")
    logger.info("📦 Collected %d parseable JSON outputs from flow chain", len(outputs))
    return outputs, sources


# ---------------------------------------------------------------------------
# Into the tools' configs
# ---------------------------------------------------------------------------


def tool_default_config(tool: object) -> Optional[tuple[str, JsonObject]]:
    """The tool's class name and ``_default_config``. Under the CrewAI harness
    ``agent.tools`` holds KasalToolAdapter wrappers, and the real tool is
    ``.kasal_tool``; only a real dict is unwrapped (a bare MagicMock fakes one)."""
    inner = getattr(tool, "kasal_tool", None)
    if isinstance(getattr(inner, "_default_config", None), dict):
        tool = inner
    config = getattr(tool, "_default_config", None)
    return (type(tool).__name__, config) if isinstance(config, dict) else None


def _is_unfilled(value: object) -> bool:
    return not value or value in ("[]", "{}", "null") or len(str(value)) <= 2


def _inject_pipeline_config(
    cfg: JsonObject, prev_data: JsonObject, source: str, tool_name: str
) -> int:
    """A Pipeline Config Generator answer into the UCMV inputs.

    The generator emits a wrapper, ``{proposed_config: {...}, measures_json,
    mquery_json, relationships_json, summary}``. ``config_json`` gets
    ``proposed_config`` (or a bare pipeline-config dict itself), with any
    switches the crew set kept on top; the handoff arrays fill their own inputs.
    They are not required to be in ``cfg`` already: the UCMV crew is seeded in
    JSON mode without them, and gating on the key would skip the very data it
    needs.
    """
    count = 0
    proposed = prev_data.get("proposed_config")
    if "config_json" in cfg:
        handed_off = handoff_config(
            cfg.get("config_json"),
            proposed if isinstance(proposed, dict) else prev_data,
        )
        if handed_off is not None:
            cfg["config_json"] = handed_off
            count += 1
            logger.info(
                "📥 Injected pipeline config from %s into %s.config_json",
                source,
                tool_name,
            )
    for key in UCMV_HANDOFF_KEYS:
        payload = prev_data.get(key)
        if not payload or not _is_unfilled(cfg.get(key) or ""):
            continue
        cfg[key] = payload if isinstance(payload, str) else json.dumps(payload)
        count += 1
        size = len(payload) if isinstance(payload, list) else len(json.dumps(payload))
        logger.info(
            "📥 Injected %s (%d items) from %s into %s", key, size, source, tool_name
        )
    return count


def _is_pipeline_answer(prev_data: JsonObject) -> bool:
    if any(key in prev_data for key in _UCMV_WRAPPER_KEYS):
        return True
    return not isinstance(prev_data.get("proposed_config"), dict) and any(
        key in prev_data for key in PIPELINE_CONFIG_KEYS
    )


def _input_for(cfg: JsonObject, prev_data: JsonObject) -> Optional[str]:
    """The input of a tool with this config that takes ``prev_data``, if any.

    Whether or not it is already filled: a value given by hand stays, and the
    tool then works from that instead.
    """
    if _is_pipeline_answer(prev_data):
        return "config_json" if "config_json" in cfg else None
    if "ucmv_output" in cfg and "yaml" in prev_data:
        return "ucmv_output"
    return keyed_input(cfg, prev_data)


def tool_input_holding(tools: Sequence[object], output: str) -> Optional[str]:
    """The tool input the data in ``output`` is handed to, or None.

    Only the hand-offs made for a whole payload count. A generic key match fills
    one small value (a ``space_id``), and the rest of the output is still only in
    the text.
    """
    prev_data = extract_first_json_object(output)
    if not prev_data:
        return None
    for tool in tools:
        found = tool_default_config(tool)
        name = _input_for(found[1], prev_data) if found else None
        if name:
            return name
    return None


def _inject_output(
    cfg: JsonObject,
    prev_data: JsonObject,
    outputs: list[JsonObject],
    *,
    is_predecessor: bool,
    source: str,
    tool_name: str,
) -> int:
    """One earlier output into one tool's config; the number of keys filled."""
    if _is_pipeline_answer(prev_data):
        return _inject_pipeline_config(cfg, prev_data, source, tool_name)
    if "ucmv_output" in cfg and "yaml" in prev_data:
        if not wants_ucmv_output(cfg):
            return 0
        cfg["ucmv_output"] = json.dumps(ucmv_output_payload(prev_data, outputs))
        logger.info(
            "📥 Injected UCMV output from %s (%d chars) into %s.ucmv_output",
            source,
            len(str(cfg["ucmv_output"])),
            tool_name,
        )
        return 1
    matched, keys = keyed_handoff(cfg, prev_data)
    if matched:
        for key in keys:
            logger.info("📥 Injected %s from %s into %s", key, source, tool_name)
        return len(keys)
    if not is_predecessor:
        return 0
    # Generic: the immediate predecessor's matching keys, into empty values.
    count = 0
    for key, value in prev_data.items():
        if key in cfg and (not cfg.get(key) or cfg[key] in (None, "null", "")):
            cfg[key] = value if isinstance(value, str) else json.dumps(value)
            count += 1
    return count


def inject_chain_outputs(
    agents: Sequence[object], outputs: list[JsonObject], sources: list[str]
) -> int:
    """The chain's outputs into the agents' tool configs; the keys filled."""
    injected = 0
    for agent in agents:
        for tool in getattr(agent, "tools", None) or []:
            found = tool_default_config(tool)
            if found is None:
                continue
            tool_name, cfg = found
            for index, prev_data in enumerate(outputs):
                injected += _inject_output(
                    cfg,
                    prev_data,
                    outputs,
                    is_predecessor=index == 0,
                    source=sources[index] if index < len(sources) else "unknown",
                    tool_name=tool_name,
                )
    if injected:
        logger.info(
            "📥 Total: injected %d key(s) from flow chain into tool _default_config(s)",
            injected,
        )
    return injected
