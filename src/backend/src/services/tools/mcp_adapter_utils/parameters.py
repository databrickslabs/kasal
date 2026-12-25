"""Coerce a tool call's arguments to the types its MCP input schema declares.

An agent writes tool arguments the way the model produced them, which is often
a string for every value ("5", "true", "[1, 2]"). An MCP server validates them
against the tool's ``inputSchema`` and refuses a string where it wants a number,
so each argument is converted to the JSON-schema ``type`` of its property before
the call goes out.

The rules:

* ``None``, ``""`` and ``"null"`` mean "no value" and are dropped.
* ``number`` / ``integer`` go through ``float()`` / ``int()``; ``boolean``
  reads ``"true"``, ``"1"`` and ``"yes"`` (any case) as true.
* ``array`` / ``object`` given as a string are parsed as JSON; text that is not
  JSON is dropped, so the server never receives invalid data.
* Any other type, or none, passes through unchanged.
* A value outside the property's ``enum`` is dropped.
* A value that cannot be converted is dropped with a warning.

Pure: no I/O and no adapter state, so the adapter keeps only the schema lookup.
"""

import json
import logging
from collections.abc import Container
from typing import (
    Callable,
    Dict,
    Final,
    Mapping,
    SupportsFloat,
    SupportsIndex,
    SupportsInt,
)

logger = logging.getLogger(__name__)

#: Returned by a coercer when the argument must be left out of the call.
_SKIP: Final = object()

#: ``(argument name, value) -> converted value``, or ``_SKIP``.
_Coercer = Callable[[str, object], object]


def _is_blank(value: object) -> bool:
    """A value the model wrote for "nothing"."""
    return value is None or value == "" or value == "null"


def _to_number(_name: str, value: object) -> object:
    """``float(value)``, for exactly the values ``float()`` accepts."""
    if isinstance(value, (str, bytes, bytearray, SupportsFloat, SupportsIndex)):
        return float(value)
    raise TypeError(
        "float() argument must be a string or a real number, "
        f"not {type(value).__name__!r}"
    )


def _to_integer(_name: str, value: object) -> object:
    """``int(value)``, for exactly the values ``int()`` accepts."""
    if isinstance(value, (str, bytes, bytearray, SupportsInt, SupportsIndex)):
        return int(value)
    raise TypeError(
        "int() argument must be a string, a bytes-like object or a real number, "
        f"not {type(value).__name__!r}"
    )


def _to_boolean(_name: str, value: object) -> object:
    """A string is true when it reads true/1/yes; anything else by ``bool()``."""
    if isinstance(value, str):
        return value.lower() in ("true", "1", "yes")
    return bool(value)


def _json_text_parser(kind: str) -> _Coercer:
    """A coercer that parses a string as JSON and passes anything else through."""

    def parse(name: str, value: object) -> object:
        if not isinstance(value, str):
            return value
        try:
            parsed: object = json.loads(value)
        except json.JSONDecodeError as e:
            logger.warning(
                "Failed to parse %s parameter %s='%s' as JSON: %s. Skipping parameter.",
                kind,
                name,
                value,
                e,
            )
            return _SKIP
        return parsed

    return parse


#: JSON-schema ``type`` -> how a value is brought to it. Unlisted types
#: (``string``, a list of types, none at all) keep the value as given.
_COERCERS: Final[Dict[str, _Coercer]] = {
    "number": _to_number,
    "integer": _to_integer,
    "boolean": _to_boolean,
    "array": _json_text_parser("array"),
    "object": _json_text_parser("object"),
}


def _coerce(name: str, value: object, param_type: object) -> object:
    """One argument converted to its schema type, or ``_SKIP``."""
    coercer = _COERCERS.get(param_type) if isinstance(param_type, str) else None
    return coercer(name, value) if coercer is not None else value


def _enum_allows(prop_schema: Mapping[str, object], value: object) -> bool:
    """Whether ``value`` is one of the property's ``enum`` values (if it has one).

    An ``enum`` that is not a collection is no constraint at all.
    """
    allowed = prop_schema.get("enum")
    if "enum" not in prop_schema or not isinstance(allowed, Container):
        return True
    return value in allowed


def coerce_to_schema(
    properties: Mapping[str, Mapping[str, object]],
    parameters: Mapping[str, object],
) -> Dict[str, object]:
    """The arguments the call should send, each converted to its property's type.

    ``properties`` is the ``properties`` object of the tool's input schema.
    Arguments that are blank, unparseable, unconvertible or outside the
    property's ``enum`` are left out (see the module docstring).
    """
    converted: Dict[str, object] = {}
    for name, value in parameters.items():
        if _is_blank(value):
            logger.debug("Skipping null/empty parameter: %s", name)
            continue
        prop_schema = properties.get(name, {})
        param_type = prop_schema.get("type")
        try:
            coerced = _coerce(name, value, param_type)
            if coerced is _SKIP:
                continue
            converted[name] = coerced
            if not _enum_allows(prop_schema, coerced):
                logger.warning(
                    "Parameter %s=%s not in allowed enum values: %s",
                    name,
                    coerced,
                    prop_schema["enum"],
                )
                del converted[name]
        except (ValueError, TypeError) as e:
            logger.warning(
                "Failed to convert parameter %s=%s to %s: %s",
                name,
                value,
                param_type,
                e,
            )
    return converted
