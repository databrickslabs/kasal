"""Response stand-ins shared by the scheduler router tests."""

from datetime import datetime


# Mock schedule response model
class MockScheduleResponse:
    def __init__(
        self,
        id=1,
        name="Test Schedule",
        cron_expression="0 9 * * *",
        is_active=True,
        agents_yaml=None,
        tasks_yaml=None,
    ):
        self.id = id
        self.name = name
        self.cron_expression = cron_expression
        self.is_active = is_active
        self.agents_yaml = agents_yaml or {"agent1": {"role": "tester"}}
        self.tasks_yaml = tasks_yaml or {"task1": {"description": "test task"}}
        self.inputs = {"input1": "value1"}
        self.model = "gpt-4o-mini"
        self.last_run_at = None
        self.next_run_at = datetime.utcnow()
        self.created_at = datetime.utcnow()
        self.updated_at = datetime.utcnow()

    def model_dump(self):
        """Mock model_dump for Pydantic compatibility."""
        return {
            "id": self.id,
            "name": self.name,
            "cron_expression": self.cron_expression,
            "is_active": self.is_active,
            "agents_yaml": self.agents_yaml,
            "tasks_yaml": self.tasks_yaml,
            "inputs": self.inputs,
            "model": self.model,
            "last_run_at": self.last_run_at,
            "next_run_at": self.next_run_at.isoformat() if self.next_run_at else None,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
        }


# Mock scheduler job response model
class MockSchedulerJobResponse:
    def __init__(self, id=1, name="Test Job", schedule="0 9 * * *", enabled=True):
        self.id = id
        self.name = name
        self.description = "Test scheduler job"
        self.schedule = schedule
        self.enabled = enabled
        self.job_data = {"config": "test"}
        self.created_at = datetime.utcnow()
        self.updated_at = datetime.utcnow()
        self.last_run_at = None
        self.next_run_at = datetime.utcnow()

    def model_dump(self):
        """Mock model_dump for Pydantic compatibility."""
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "schedule": self.schedule,
            "enabled": self.enabled,
            "job_data": self.job_data,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "last_run_at": self.last_run_at,
            "next_run_at": self.next_run_at.isoformat() if self.next_run_at else None,
        }


# Mock schedule list response
class MockScheduleListResponse:
    def __init__(self, schedules, count):
        self.schedules = schedules
        self.count = count
