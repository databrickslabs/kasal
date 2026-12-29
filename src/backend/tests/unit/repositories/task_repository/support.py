"""Task model and result stand-ins for the TaskRepository tests."""

from datetime import datetime


# Mock task model
class MockTask:
    def __init__(
        self,
        id="task-123",
        name="Test Task",
        description="Test Description",
        agent_id="agent-123",
        config=None,
        output_pydantic=None,
        output_json=None,
        output_file=None,
        callback=None,
        guardrail=None,
        markdown=None,
        group_id="group-123",
        created_by_email="test@example.com",
        created_at=None,
        updated_at=None,
    ):
        self.id = id
        self.name = name
        self.description = description
        self.agent_id = agent_id
        self.config = config or {}
        self.output_pydantic = output_pydantic
        self.output_json = output_json
        self.output_file = output_file
        self.callback = callback
        self.guardrail = guardrail
        self.markdown = markdown
        self.group_id = group_id
        self.created_by_email = created_by_email
        self.created_at = created_at or datetime.utcnow()
        self.updated_at = updated_at or datetime.utcnow()


# Mock SQLAlchemy result objects
class MockScalars:
    def __init__(self, results):
        self.results = results

    def first(self):
        return self.results[0] if self.results else None

    def all(self):
        return self.results


class MockResult:
    def __init__(self, results):
        self._scalars = MockScalars(results)

    def scalars(self):
        return self._scalars
