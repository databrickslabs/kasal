"""The truncation-tolerant reader under ``scan_partial``: what counts as complete."""

import json

import pytest

from src.services.a2ui.stream import apply_messages, scan_partial

_TRICKY = {"id": "t", "component": "Text", "text": 'a } ] { [ \\" end\\\\'}


def test_brackets_and_escapes_inside_a_string_do_not_close_the_component():
    body = json.dumps({"surfaceKind": "deck", "components": [_TRICKY]})
    out = scan_partial(body)
    assert out.complete is True
    assert out.components == [_TRICKY]


@pytest.mark.parametrize("cut", [1, 5, 12, 20])
def test_a_component_cut_anywhere_is_not_read(cut):
    complete = json.dumps({"id": "a", "component": "Text"})
    text = json.dumps(_TRICKY)
    body = '{"components": [' + complete + ", " + text[:-cut]
    out = scan_partial(body)
    assert out.components == [{"id": "a", "component": "Text"}]
    assert out.complete is False


def test_a_buffer_ending_in_a_backslash_is_still_open():
    out = scan_partial('{"surfaceKind": "deck\\')
    assert out.surface_kind is None


def test_a_number_waits_for_its_delimiter_and_a_non_string_kind_is_ignored():
    assert scan_partial('{"root": "r", "surfaceKind": 12').root == "r"
    out = scan_partial('{"surfaceKind": 12, "root": "r"}')
    assert out.surface_kind is None and out.root == "r" and out.complete


def test_replay_creates_updates_and_deletes():
    messages = [
        {"updateComponents": {"components": [{"id": "x"}]}},  # before create: dropped
        {"createSurface": {"surfaceKind": "deck", "root": "r", "components": []}},
        {"updateComponents": {"components": [{"id": "a", "v": 1}, {"id": "b"}]}},
        {"updateComponents": {"components": [{"id": "a", "v": 2}]}},
        {"updateDataModel": {"path": "/k~1x", "value": 1}},
        {"updateDataModel": {"path": "/gone", "value": 2}},
        {"updateDataModel": {"path": "/gone", "value": None}},
        "not a message",
    ]
    assert apply_messages(messages) == {
        "surfaceKind": "deck",
        "root": "r",
        "components": [{"id": "a", "v": 2}, {"id": "b"}],
        "dataModel": {"k/x": 1},
    }
    assert apply_messages(messages + [{"deleteSurface": {}}]) is None


def test_a_root_data_model_update_replaces_the_whole_model():
    base = [{"createSurface": {"dataModel": {"a": 1}}}]
    assert apply_messages(base + [{"updateDataModel": {"value": {"b": 2}}}])[
        "dataModel"
    ] == {"b": 2}
    assert (
        apply_messages(base + [{"updateDataModel": {"path": "/", "value": 3}}])[
            "dataModel"
        ]
        == {}
    )
