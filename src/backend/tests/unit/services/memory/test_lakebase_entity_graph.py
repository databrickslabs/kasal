"""How memory rows become the entity graph the Memory browser draws."""

import json

import pytest

from src.services.memory.config.lakebase_service import _entity_graph


def _row(record_id, content="", metadata=None, agent="a", crew="c", score=0.5):
    return (record_id, crew, agent, content, metadata, score)


def test_a_named_entity_keeps_its_descriptive_metadata_only():
    meta = {"entity_name": "Acme", "entity_type": "company", "region": "EU"}
    graph = _entity_graph([_row("r1", "text", json.dumps(meta))])
    (node,) = graph["entities"]
    assert node["id"] == node["name"] == "Acme"
    assert node["type"] == "company"
    assert node["attributes"] == {
        "agent": "a",
        "crew_id": "c",
        "content": "text",
        "score": 0.5,
        "region": "EU",
    }


def test_without_a_name_the_content_names_the_entity():
    graph = _entity_graph([_row("r1", "x" * 100, None)])
    (node,) = graph["entities"]
    assert node["name"] == "x" * 80
    assert node["type"] == "entity"


def test_an_entity_seen_twice_is_one_node():
    rows = [
        _row("r1", metadata={"name": "Acme"}),
        _row("r2", metadata={"name": "Acme"}),
    ]
    assert [e["id"] for e in _entity_graph(rows)["entities"]] == ["Acme"]


def test_related_names_become_edges_and_bare_nodes():
    rows = [_row("r1", metadata={"name": "Acme", "related_to": "Bob, , Carol"})]
    graph = _entity_graph(rows)
    assert graph["relationships"] == [
        {"source": "Acme", "target": "Bob", "type": "related_to"},
        {"source": "Acme", "target": "Carol", "type": "related_to"},
    ]
    assert [e["id"] for e in graph["entities"]] == ["Acme", "Bob", "Carol"]
    assert graph["entities"][1]["attributes"] == {}


def test_a_relationships_list_is_read_and_non_strings_are_named():
    rows = [_row("r1", metadata={"name": "Acme", "relationships": ["Bob", 7]})]
    targets = [r["target"] for r in _entity_graph(rows)["relationships"]]
    assert targets == ["Bob", "7"]


def test_unreadable_json_metadata_counts_as_none():
    (node,) = _entity_graph([_row("r1", "text", "{not json")])["entities"]
    assert node["name"] == "text"


def test_metadata_that_is_not_an_object_fails_the_whole_fetch():
    """The caller turns this into an empty graph, as it did before."""
    with pytest.raises(TypeError):
        _entity_graph([_row("r1", "text", json.dumps(["a", "b"]))])
