"""Engine-config model and result stand-ins for the EngineConfigRepository tests."""

from datetime import datetime


# Mock engine config model
class MockEngineConfig:
    def __init__(
        self,
        id=1,
        engine_name="test_engine",
        engine_type="workflow",
        config_key="test_key",
        config_value="test_value",
        enabled=True,
        description="Test Description",
        created_at=None,
        updated_at=None,
    ):
        self.id = id
        self.engine_name = engine_name
        self.engine_type = engine_type
        self.config_key = config_key
        self.config_value = config_value
        self.enabled = enabled
        self.description = description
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
