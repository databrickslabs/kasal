"""Schedule model and result stand-ins for the ScheduleRepository tests."""

from datetime import datetime, timezone


# Mock schedule model
class MockSchedule:
    def __init__(
        self,
        id=1,
        name="Test Schedule",
        description="Test Description",
        cron_expression="0 9 * * *",
        is_active=True,
        group_id="group-123",
        crew_id="crew-123",
        last_run_at=None,
        next_run_at=None,
        created_at=None,
        updated_at=None,
    ):
        self.id = id
        self.name = name
        self.description = description
        self.cron_expression = cron_expression
        self.is_active = is_active
        self.group_id = group_id
        self.crew_id = crew_id
        self.last_run_at = last_run_at
        self.next_run_at = next_run_at or datetime.now(timezone.utc)
        self.created_at = created_at or datetime.now(timezone.utc)
        self.updated_at = updated_at or datetime.now(timezone.utc)


# Mock SQLAlchemy result objects
class MockScalars:
    def __init__(self, results):
        self.results = results

    def all(self):
        return self.results


class MockResult:
    def __init__(self, results, scalar_result=None):
        self._scalars = MockScalars(results)
        self._scalar_result = (
            scalar_result
            if scalar_result is not None
            else (results[0] if results else None)
        )

    def scalars(self):
        return self._scalars

    def scalar_one_or_none(self):
        return self._scalar_result
