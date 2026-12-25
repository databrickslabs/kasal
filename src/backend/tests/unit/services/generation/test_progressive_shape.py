"""Plan shaping: the caps, orphans and the sequential chain, applied to the LLM's plan."""

from src.services.generation.crew.progressive_caps import GenerationCaps
from src.services.generation.crew.progressive_shape import shape_plan


def _caps(max_agents, max_tasks):
    return GenerationCaps(max_agents=max_agents, max_tasks=max_tasks)


def test_single_sequential_step_keeps_the_last_agent_and_task():
    """The final step produces the deliverable, so truncation keeps it."""
    agents, tasks, process = shape_plan(
        [{"name": "Scraper"}, {"name": "Builder"}],
        [
            {"name": "Scrape", "assigned_agent": "Scraper"},
            {"name": "Build", "assigned_agent": "Builder"},
        ],
        "sequential",
        _caps(1, 1),
        "gen",
    )
    assert [a["name"] for a in agents] == ["Builder"]
    assert [t["name"] for t in tasks] == ["Build"]
    assert process == "sequential"


def test_orphan_tasks_are_reassigned_and_agents_without_tasks_dropped():
    agents, tasks, _ = shape_plan(
        [{"name": "A"}, {"name": "Orphan"}],
        [{"name": "T1", "assigned_agent": "Ghost"}],
        "parallel",
        _caps(2, 2),
        "gen",
    )
    assert tasks[0]["assigned_agent"] == "A"
    assert [a["name"] for a in agents] == ["A"]


def test_sequential_plan_chains_each_task_to_the_previous_one():
    _, tasks, _ = shape_plan(
        [{"name": "A"}],
        [
            {"name": "T1", "assigned_agent": "A", "context": []},
            {"name": "T2", "assigned_agent": "A", "context": []},
        ],
        "sequential",
        _caps(1, 2),
        "gen",
    )
    assert tasks[1]["context"] == ["T1"]


def test_a_context_that_is_not_a_list_names_no_task_and_is_chained_as_empty():
    """HEAD filtered a string context character by character: nothing survived,
    so a sequential plan chained the task to its predecessor. Keep that result."""
    _, tasks, _ = shape_plan(
        [{"name": "A"}],
        [
            {"name": "T1", "assigned_agent": "A", "context": []},
            {"name": "T2", "assigned_agent": "A", "context": "T1"},
        ],
        "sequential",
        _caps(1, 2),
        "gen",
    )
    assert tasks[1]["context"] == ["T1"]


def test_empty_plan_degrades_to_one_responder():
    agents, tasks, process = shape_plan([], [], "parallel", _caps(3, 6), "gen")
    assert [a["name"] for a in agents] == ["Assistant"]
    assert [t["name"] for t in tasks] == ["Chat response"]
    assert process == "sequential"
