"""Recover JSON from LLM output without database or service dependencies.

This parser repairs malformed/truncated responses and accepts dictionaries and
arrays. Keep it distinct from json_extraction.extract_json_dict, whose contract
is to extract a valid dictionary or return None without structural repair.

``robust_json_parser`` runs a fixed ladder of recovery steps (``_STEPS``). Each
step gets the text left by the step before it and returns ``(parsed, text)``:
the parsed value, or ``_UNPARSED`` to move on, and the text the next step
starts from. Most steps hand the text on unchanged; the fenced-block and
embedded-span steps narrow it to what they extracted. The order matters and is
part of the contract: an earlier step that succeeds wins.
"""

import json
import logging
import re
from typing import Any, Callable

# Preserve the existing logger name for log filters and observability.
logger = logging.getLogger("src.utils.prompt_utils")

# Reasoning models (Qwen3, DeepSeek-R1-style, gpt-oss) wrap or precede the JSON
# in thinking blocks, which break every downstream parser.
_REASONING_BLOCK = re.compile(
    r"<(think|thinking|reasoning|analysis)>[\s\S]*?</\1>", re.IGNORECASE
)
# Truncated thinking: a block opened and the JSON only begins after its close.
_REASONING_PREFIX = re.compile(
    r"^[\s\S]*?</(?:think|thinking|reasoning|analysis)>", re.IGNORECASE
)
_CODE_BLOCK = re.compile(r"```(?:json)?\s*([\s\S]*?)\s*```")
_TRUNCATED_CODE_BLOCK = re.compile(r"```(?:json)?\s*([\s\S]+)")
_JSON_SPAN = re.compile(r"({[\s\S]*}|\[[\s\S]*\])")
_BARE_KEY = re.compile(r"([{,])\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*:")
_TRAILING_COMMA = re.compile(r",\s*([\]}])")
_VALUELESS_FIELD = re.compile(r'("(?:[^"\\]|\\.)*")\s*:\s*(?![\{\}\[\]"0-9a-zA-Z-])')
_QUOTE_BEFORE_CLOSER = re.compile(r'(?<!\\)"(?=\s*[,}\]])')
_DANGLING_KEY = re.compile(r'[,\s]*"(?:[^"\\]|\\.)*"\s*:\s*$')

_CLOSER_OF = {"{": "}", "[": "]"}
_OPENER_OF = {"}": "{", "]": "["}


class _Unparsed:
    """Marks a step that produced no JSON. ``None`` cannot: ``null`` parses to it."""


_UNPARSED = _Unparsed()

# (pattern, note logged when it matches, note logged when its body fails to parse)
_FENCES = (
    (
        _CODE_BLOCK,
        "Extracted JSON from code block",
        "Code block extraction didn't yield valid JSON, continuing...",
    ),
    (
        _TRUNCATED_CODE_BLOCK,
        "Extracted JSON from truncated code block (no closing ```)",
        "Truncated code block extraction didn't yield valid JSON, continuing...",
    ),
)


def _advance_in_string(ch: str, escaped: bool) -> tuple[bool, bool]:
    """Return ``(still_in_string, escaped)`` after reading ``ch`` inside a string."""
    if escaped:
        return True, False
    if ch == "\\":
        return True, True
    return ch != '"', False


def _repair_json_structure(s: str) -> str:
    """Single-pass, string-aware structural repair of brace/bracket nesting.

    Drops spurious or mismatched closing tokens (e.g. a model emitting an extra
    ``}`` inside an array: ``[{...}},{...}]``) and appends any closers still
    missing at the end. Also strips trailing commas before closers. Returns a
    best-effort repaired string; the caller still validates with json.loads.
    """
    out: list[str] = []
    stack: list[str] = []
    in_str = False
    esc = False
    for ch in s:
        if in_str:
            in_str, esc = _advance_in_string(ch, esc)
        elif ch == '"':
            in_str = True
        elif ch in _CLOSER_OF:
            stack.append(ch)
        elif ch in _OPENER_OF:
            if not stack or stack[-1] != _OPENER_OF[ch]:
                continue  # spurious or mismatched closer: drop it
            stack.pop()
        out.append(ch)
    out.extend(_CLOSER_OF[opener] for opener in reversed(stack))
    return _TRAILING_COMMA.sub(r"\1", "".join(out))


def _loads_or_note(candidate: str, failure_note: str) -> object:
    """Parse ``candidate``; on a decode error log ``failure_note`` and return _UNPARSED."""
    try:
        return json.loads(candidate)
    except json.JSONDecodeError:
        logger.info(failure_note)
        return _UNPARSED


def _strip_reasoning_blocks(text: str) -> str:
    """Remove thinking blocks, including a truncated one closed before the JSON."""
    return _REASONING_PREFIX.sub("", _REASONING_BLOCK.sub("", text)).strip()


def _first_opener_index(text: str) -> int:
    """Index of the first ``{`` or ``[``, or -1 when there is neither."""
    found = [index for index in (text.find("{"), text.find("[")) if index != -1]
    return min(found, default=-1)


def _balanced_end(text: str, start: int) -> int | None:
    """Index of the closer that balances the opener at ``start``, if any.

    String-aware; a backslash escapes the next character wherever it appears.
    """
    depth = 0
    in_str = False
    esc = False
    for index in range(start, len(text)):
        ch = text[index]
        if esc:
            esc = False
        elif ch == "\\":
            esc = True
        elif ch == '"':
            in_str = not in_str
        elif in_str:
            continue
        elif ch in "{[":
            depth += 1
        elif ch in "}]":
            depth -= 1
            if depth == 0:
                return index
    return None


def _unclosed(s: str) -> tuple[bool, list[str]]:
    """Scan ``s``; return whether it ends inside a string, and the closers owed.

    Braces inside strings are ignored and an escape inside a string skips the
    next character. A closer that does not match the innermost opener is
    ignored rather than treated as an error.
    """
    closers: list[str] = []
    in_str = False
    index = 0
    while index < len(s):
        ch = s[index]
        if ch == "\\" and in_str:
            index += 2
            continue
        if ch == '"':
            in_str = not in_str
        elif not in_str and ch in _CLOSER_OF:
            closers.append(_CLOSER_OF[ch])
        elif not in_str and ch in "]}" and closers and closers[-1] == ch:
            closers.pop()
        index += 1
    return in_str, closers


# --- Recovery steps: each takes the text and returns (parsed, next text) ------


def _parse_direct(text: str) -> tuple[object, str]:
    """Step 0: the text may already be valid JSON."""
    return (
        _loads_or_note(text, "Initial JSON parsing failed, attempting recovery"),
        text,
    )


def _parse_balanced_prefix(text: str) -> tuple[object, str]:
    """Step 0b: the first COMPLETE top-level value, ignoring trailing prose.

    Balanced-brace scanning (string/escape aware) is more reliable than the
    greedy span regex when the model appends prose after a valid object.
    """
    start = _first_opener_index(text)
    end = None if start == -1 else _balanced_end(text, start)
    if end is None:
        return _UNPARSED, text
    note = "Balanced-brace extraction didn't yield valid JSON, continuing..."
    return _loads_or_note(text[start : end + 1], note), text


def _parse_structurally_repaired(text: str) -> tuple[object, str]:
    """Step 0c: drop spurious/mismatched closers and append missing ones.

    Fixes the common reasoning-model error of an extra '}' or ']' inside a
    value, e.g. ``[{...}},{...}]``.
    """
    try:
        return json.loads(_repair_json_structure(text)), text
    except (json.JSONDecodeError, Exception):
        logger.info("Structural brace repair didn't yield valid JSON, continuing...")
    return _UNPARSED, text


def _parse_fenced(text: str) -> tuple[object, str]:
    """Steps 1 and 1b: the body of a markdown code block, closed or truncated.

    A matched block becomes the text for every later step even when its body
    does not parse.
    """
    for pattern, found_note, failure_note in _FENCES:
        match = pattern.search(text)
        if not match:
            continue
        text = match.group(1).strip()
        logger.info(found_note)
        parsed = _loads_or_note(text, failure_note)
        if parsed is not _UNPARSED:
            return parsed, text
    return _UNPARSED, text


def _parse_embedded_span(text: str) -> tuple[object, str]:
    """Step 2: the widest ``{...}`` or ``[...]`` span; later steps keep it."""
    match = _JSON_SPAN.search(text)
    if not match:
        return _UNPARSED, text
    span = match.group(0)
    logger.info("Extracted JSON object/array from text")
    note = "JSON extraction didn't yield valid JSON, continuing..."
    return _loads_or_note(span, note), span


# --- The fix chain (steps 3-8): each fix builds on the previous one's output --


def _quote_bare_keys(text: str) -> str:
    fixed = _BARE_KEY.sub(r'\1"\2":', text)
    logger.info("Attempting to fix missing quotes around keys")
    return fixed


def _drop_trailing_commas(text: str) -> str:
    fixed = _TRAILING_COMMA.sub(r"\1", text)
    logger.info("Attempting to fix trailing commas")
    return fixed


def _null_valueless_fields(text: str) -> str:
    """Give fields that are missing a value (or truncated) a ``null``."""
    fixed = _VALUELESS_FIELD.sub(r"\1: null", text)
    logger.info("Fixed truncated field values")
    return fixed


def _close_unbalanced(text: str) -> str:
    """Append missing closers, counting braces without regard to strings."""
    if text.count("{") > text.count("}"):
        stack = []
        for char in text:
            if char in _CLOSER_OF:
                stack.append(_CLOSER_OF[char])
            elif char in "]}" and stack and stack[-1] == char:
                stack.pop()
        logger.info(f"Added balanced closing braces: {''.join(reversed(stack))}")
        return text + "".join(reversed(stack))
    missing_brackets = text.count("[") - text.count("]")
    if missing_brackets > 0:
        logger.info(f"Added {missing_brackets} closing brackets")
        return text + "]" * missing_brackets
    return text


def _complete_dangling_tail(text: str) -> str:
    """Finish a value cut off after a colon, an open brace or an open bracket."""
    if text.strip().endswith(":"):
        text += " null"
        logger.info("Added null value for incomplete field")
    if text.strip().endswith("{"):
        text += "}"
        logger.info("Completed truncated object")
    elif text.strip().endswith("["):
        text += "]"
        logger.info("Completed truncated array")
    return text


def _unescape_quotes(text: str) -> str:
    fixed = _QUOTE_BEFORE_CLOSER.sub('\\"', text.replace('\\"', '"'))
    logger.info("Attempting to fix quote escaping issues")
    return fixed


_FIX_CHAIN: tuple[tuple[Callable[[str], str], str], ...] = (
    (_quote_bare_keys, "Fixing quotes didn't yield valid JSON, continuing..."),
    (
        _drop_trailing_commas,
        "Fixing trailing commas didn't yield valid JSON, continuing...",
    ),
    (
        _null_valueless_fields,
        "Fixing truncated values didn't yield valid JSON, continuing...",
    ),
    (
        _close_unbalanced,
        "Fixing unbalanced braces didn't yield valid JSON, continuing...",
    ),
    (_complete_dangling_tail, "Adding null values didn't yield valid JSON"),
    (_unescape_quotes, "Fixing quote escaping didn't yield valid JSON"),
)


def _parse_with_fix_chain(text: str) -> tuple[object, str]:
    """Steps 3-8: apply each fix cumulatively, trying to parse after each one.

    The fixes work on a copy; the next step starts again from ``text``.
    """
    fixed = text
    for fix, failure_note in _FIX_CHAIN:
        fixed = fix(fixed)
        parsed = _loads_or_note(fixed, failure_note)
        if parsed is not _UNPARSED:
            return parsed, text
    return _UNPARSED, text


def _close_truncated(text: str) -> str:
    """Close an open string, drop a dangling key, then balance the closers."""
    truncated = text.strip()
    ends_in_string, _ = _unclosed(truncated)
    if ends_in_string:
        truncated += '"'
        logger.info("Closed open string in truncated JSON")

    # Drop a dangling key with no value (truncated right after the colon),
    # e.g. ...,"role": — and any trailing separator, so the balance step
    # below produces valid JSON instead of `"role":}`.
    truncated = _DANGLING_KEY.sub("", truncated)
    truncated = truncated.rstrip().rstrip(",:").rstrip()

    _, closers = _unclosed(truncated)
    if closers:
        truncated += "".join(reversed(closers))
        logger.info(
            f"Balanced {len(closers)} unclosed braces/brackets in truncated JSON"
        )
    return _TRAILING_COMMA.sub(r"\1", truncated)


def _parse_truncation_recovered(text: str) -> tuple[object, str]:
    """Step 9: aggressive truncation recovery on the text before the fix chain."""
    try:
        return json.loads(_close_truncated(text)), text
    except (json.JSONDecodeError, Exception):
        logger.info("Aggressive truncation recovery didn't yield valid JSON")
    return _UNPARSED, text


_STEPS: tuple[Callable[[str], tuple[object, str]], ...] = (
    _parse_direct,
    _parse_balanced_prefix,
    _parse_structurally_repaired,
    _parse_fenced,
    _parse_embedded_span,
    _parse_with_fix_chain,
    _parse_truncation_recovered,
)


def robust_json_parser(text: str) -> Any:
    """
    Parse JSON with advanced error recovery for LLM outputs.

    Handles common issues in LLM-generated JSON including:
    - JSON embedded in markdown code blocks
    - Extra text before/after JSON
    - Missing quotes around keys
    - Trailing commas
    - Unbalanced braces
    - Incorrectly escaped quotes
    - Truncated or incomplete JSON

    Args:
        text: String containing potential JSON

    Returns:
        Parsed JSON as Python dict/list or raises ValueError if parsing fails
    """
    if not text or not text.strip():
        raise ValueError("Empty text cannot be parsed as JSON")

    remaining = _strip_reasoning_blocks(text)
    for step in _STEPS:
        parsed, remaining = step(remaining)
        if parsed is not _UNPARSED:
            return parsed

    # Log failure details for debugging. Log the FULL content (capped) and its
    # length — the previous 100-char preview hid the real failure point (e.g.
    # mid-array truncation from an exhausted max_tokens budget).
    logger.error(
        "Failed to parse JSON after all recovery attempts "
        f"(len={len(text)}): {text[:4000]!r}"
    )
    raise ValueError(
        "Could not parse response as JSON after multiple recovery attempts"
    )
