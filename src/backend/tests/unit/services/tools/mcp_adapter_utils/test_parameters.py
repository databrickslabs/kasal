"""Tool-call arguments coerced to the types an MCP input schema declares."""

from decimal import Decimal

import pytest

from src.services.tools.mcp_adapter_utils.parameters import coerce_to_schema


def _props(**types):
    return {name: {"type": t} for name, t in types.items()}


@pytest.mark.parametrize(
    "param_type,value,expected",
    [
        ("number", "3.5", 3.5),
        ("number", 2, 2.0),
        ("number", Decimal("1.25"), 1.25),
        ("integer", "42", 42),
        ("integer", 3.9, 3),
        ("boolean", "YES", True),
        ("boolean", "off", False),
        ("boolean", 0, False),
        ("array", "[1, 2]", [1, 2]),
        ("array", [3], [3]),
        ("object", '{"a": 1}', {"a": 1}),
        ("string", 7, 7),
        (None, "kept", "kept"),
        (["string", "null"], "kept", "kept"),
    ],
)
def test_each_schema_type_is_coerced(param_type, value, expected):
    props = {"x": {"type": param_type}} if param_type is not None else {"x": {}}
    assert coerce_to_schema(props, {"x": value}) == {"x": expected}


@pytest.mark.parametrize("blank", [None, "", "null"])
def test_blank_values_are_dropped(blank):
    assert coerce_to_schema(_props(x="string"), {"x": blank}) == {}


@pytest.mark.parametrize(
    "param_type,value",
    [
        ("integer", "not-a-number"),
        ("number", "abc"),
        ("number", [1]),
        ("integer", {"a": 1}),
        ("array", "not-json"),
        ("object", "{bad}"),
    ],
)
def test_unconvertible_values_are_dropped(param_type, value):
    assert coerce_to_schema(_props(x=param_type), {"x": value}) == {}


def test_a_value_outside_the_enum_is_dropped():
    props = {"color": {"type": "string", "enum": ["red", "blue"]}}
    assert coerce_to_schema(props, {"color": "green"}) == {}
    assert coerce_to_schema(props, {"color": "red"}) == {"color": "red"}


def test_an_enum_that_is_not_a_collection_constrains_nothing():
    props = {"x": {"type": "string", "enum": None}}
    assert coerce_to_schema(props, {"x": "anything"}) == {"x": "anything"}


def test_an_argument_without_a_schema_property_passes_through():
    assert coerce_to_schema(_props(a="integer"), {"a": "1", "b": "two"}) == {
        "a": 1,
        "b": "two",
    }


def test_a_property_schema_that_is_not_an_object_raises_for_the_caller():
    """The adapter falls back to the raw arguments on this; it must not be
    swallowed here as a per-argument conversion failure."""
    with pytest.raises(AttributeError):
        coerce_to_schema({"x": True}, {"x": "1"})
