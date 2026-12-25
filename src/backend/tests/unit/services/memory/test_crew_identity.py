"""The crew id a run's memory lives under. A changed id orphans every stored memory,
so the hashed values are pinned to what the previous implementation produced."""

import pytest

from src.services.memory.run.crew_identity import crew_id_for
from src.services.memory.run.crew_memory import CrewMemoryService


@pytest.mark.parametrize(
    "config,crew_id",
    [
        (
            {
                "group_id": "g1",
                "agents": [{"role": "B"}, {"role": "A"}, "not an agent"],
                "tasks": [{"name": "t2"}, {"description": "d" * 80}],
                "name": "crew",
                "model": "m",
            },
            "g1_crew_4c7d82c4",
        ),
        ({"agents": [], "tasks": []}, "default_crew_abc00160"),
        ({"group_id": "g", "crew": {"name": "inner"}}, "g_crew_6043fd7f"),
        ({"group_id": "g", "crew_id": "abc"}, "g_abc"),
        ({"group_id": "g", "crew_id": "g_abc"}, "g_abc"),
        ({"group_id": "g", "database_crew_id": 7}, "g_crew_db_7"),
    ],
)
def test_the_crew_id_is_stable(config, crew_id):
    assert crew_id_for(config) == crew_id
    assert CrewMemoryService(config).generate_crew_id() == crew_id


def test_order_and_run_name_do_not_change_the_id():
    base = {"group_id": "g", "agents": [{"role": "A"}, {"role": "B"}]}
    swapped = {"group_id": "g", "agents": [{"role": "B"}, {"role": "A"}]}
    renamed = {**base, "run_name": "run-123"}
    assert crew_id_for(base) == crew_id_for(swapped) == crew_id_for(renamed)


def test_two_groups_never_share_an_id():
    crew = {"agents": [{"role": "A"}], "name": "same"}
    assert crew_id_for({**crew, "group_id": "a"}) != crew_id_for(
        {**crew, "group_id": "b"}
    )


def test_a_missing_role_is_hashed_as_written():
    """A None role hashes as JSON null, not the text "None" (that is a new id)."""
    import hashlib
    import json

    config = {"group_id": "g", "agents": [{"role": None}]}
    payload = json.dumps(
        {
            "agent_roles": [None],
            "task_names": [],
            "crew_name": "unnamed_crew",
            "model": "default",
            "group_id": "g",
        },
        sort_keys=True,
    )
    digest = hashlib.md5(payload.encode(), usedforsecurity=False).hexdigest()
    assert crew_id_for(config) == f"g_crew_{digest[:8]}"
