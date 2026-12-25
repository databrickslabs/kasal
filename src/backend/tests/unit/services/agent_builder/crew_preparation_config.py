"""The crew configuration the CrewPreparation tests share: two agents, two tasks.

The second task reads the first (``context``) and is stored as async, which the
sequential crew process overrides.
"""

from typing import Any, Dict


def sample_crew_config() -> Dict[str, Any]:
    """A fresh copy on every call, since the tests mutate it."""
    return {
        "agents": [
            {
                "name": "researcher",
                "role": "Senior Research Analyst",
                "goal": "Research AI trends",
                "backstory": "Expert AI researcher",
                "tools": ["search_tool"],
                "verbose": True,
            },
            {
                "name": "writer",
                "role": "Content Writer",
                "goal": "Write reports",
                "backstory": "Experienced writer",
                "tools": ["write_tool"],
                "verbose": False,
            },
        ],
        "tasks": [
            {
                "id": "research_task",
                "name": "research_task",
                "description": "Research AI trends",
                "agent": "researcher",
                "expected_output": "Research report",
                "tools": ["search_tool"],
                "async_execution": False,
            },
            {
                "id": "write_task",
                "name": "write_task",
                "description": "Write blog post",
                "agent": "writer",
                "expected_output": "Blog post",
                "context": ["research_task"],
                "tools": ["write_tool"],
                "async_execution": True,
            },
        ],
        "crew": {
            "process": "sequential",
            "verbose": True,
            "memory": True,
            "planning": False,
            "reasoning": False,
        },
        "model": "gpt-4",
        "max_rpm": 10,
    }
