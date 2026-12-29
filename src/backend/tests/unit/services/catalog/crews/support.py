"""The crew model double shared by the CrewService suites."""

from datetime import datetime
from uuid import uuid4


# Mock crew model
class MockCrew:
    def __init__(
        self,
        id=None,
        name="Test Crew",
        agent_ids=None,
        task_ids=None,
        nodes=None,
        edges=None,
        tool_configs=None,
        group_id="group-123",
        created_by_email="test@example.com",
        created_at=None,
        updated_at=None,
    ):
        self.id = id or uuid4()
        self.name = name
        self.agent_ids = agent_ids or []
        self.task_ids = task_ids or []
        self.nodes = nodes or []
        self.edges = edges or []
        self.tool_configs = tool_configs
        self.group_id = group_id
        self.created_by_email = created_by_email
        self.created_at = created_at or datetime.utcnow()
        self.updated_at = updated_at or datetime.utcnow()
