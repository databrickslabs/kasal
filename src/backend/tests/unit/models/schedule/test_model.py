"""Schedule model: columns, defaults, field types and indexes."""

from datetime import datetime
from unittest.mock import patch

import pytest

from src.models.schedule import Schedule
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestSchedule:
    """Test cases for Schedule model."""

    def test_schedule_creation(self):
        """Test basic Schedule creation."""
        agents_config = [{"name": "agent1", "role": "analyst"}]
        tasks_config = [{"name": "task1", "description": "analyze data"}]

        schedule = Schedule(
            name="Daily Analysis",
            cron_expression="0 9 * * *",
            agents_yaml=agents_config,
            tasks_yaml=tasks_config,
        )

        assert schedule.name == "Daily Analysis"
        assert schedule.cron_expression == "0 9 * * *"
        assert schedule.agents_yaml == agents_config
        assert schedule.tasks_yaml == tasks_config

    def test_schedule_required_fields(self):
        """Test Schedule with required fields only."""
        agents_config = [{"name": "agent1"}]
        tasks_config = [{"name": "task1"}]

        schedule = Schedule(
            name="Basic Schedule",
            cron_expression="0 0 * * *",
            agents_yaml=agents_config,
            tasks_yaml=tasks_config,
        )

        assert schedule.name == "Basic Schedule"
        assert schedule.cron_expression == "0 0 * * *"
        assert schedule.agents_yaml == agents_config
        assert schedule.tasks_yaml == tasks_config

        # Check defaults
        assert schedule.inputs == {}
        assert schedule.is_active is True
        assert schedule.model == DEFAULT_ENGINE_MODEL
        assert schedule.last_run_at is None
        assert schedule.next_run_at is None

    def test_schedule_with_all_fields(self):
        """Test Schedule creation with all fields."""
        agents_config = [
            {"name": "agent1", "role": "analyst", "tools": ["sql", "python"]}
        ]
        tasks_config = [{"name": "task1", "description": "comprehensive analysis"}]
        inputs_data = {"data_source": "database", "format": "json"}
        last_run = datetime(2023, 1, 1, 9, 0, 0)
        next_run = datetime(2023, 1, 2, 9, 0, 0)

        schedule = Schedule(
            name="Comprehensive Schedule",
            cron_expression="0 9 * * MON-FRI",
            agents_yaml=agents_config,
            tasks_yaml=tasks_config,
            inputs=inputs_data,
            is_active=True,
            model="gpt-4",
            last_run_at=last_run,
            next_run_at=next_run,
        )

        assert schedule.name == "Comprehensive Schedule"
        assert schedule.cron_expression == "0 9 * * MON-FRI"
        assert schedule.inputs == inputs_data
        assert schedule.is_active is True
        assert schedule.model == "gpt-4"
        assert schedule.last_run_at == last_run
        assert schedule.next_run_at == next_run

    def test_schedule_defaults(self):
        """Test Schedule default values."""
        schedule = Schedule(
            name="Default Schedule",
            cron_expression="0 12 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.inputs == {}
        assert schedule.is_active is True
        assert schedule.model == DEFAULT_ENGINE_MODEL
        assert schedule.last_run_at is None
        assert schedule.next_run_at is None

    def test_schedule_timestamps(self):
        """Test Schedule timestamp fields."""
        with patch("src.models.schedule.datetime") as mock_datetime:
            mock_now = datetime(2023, 1, 1, 12, 0, 0)
            mock_datetime.utcnow.return_value = mock_now

            schedule = Schedule(
                name="Timestamp Schedule",
                cron_expression="0 0 * * *",
                agents_yaml=[],
                tasks_yaml=[],
            )

            assert schedule.created_at == mock_now
            assert schedule.updated_at == mock_now

    def test_schedule_group_fields(self):
        """Test Schedule group-related fields."""
        schedule = Schedule(
            name="Group Schedule",
            cron_expression="0 6 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            group_id="group_123",
            created_by_email="user@group.com",
        )

        assert schedule.group_id == "group_123"
        assert schedule.created_by_email == "user@group.com"

    def test_schedule_group_fieldsAdditionalCases(self):
        """Test Schedule group fields."""
        schedule = Schedule(
            name="Group Schedule",
            cron_expression="0 18 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            group_id="group_456",
        )

        assert schedule.group_id == "group_456"

    def test_schedule_inactive(self):
        """Test Schedule with is_active=False."""
        schedule = Schedule(
            name="Inactive Schedule",
            cron_expression="0 0 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            is_active=False,
        )

        assert schedule.is_active is False

    def test_schedule_rejects_removed_planning_column(self):
        """Regression: the ``schedule.planning`` column was dropped along with
        the CrewAI-style planner, so the ORM rejects it outright.

        Formerly ``test_schedule_planning_enabled``. ``model`` survives and is
        still settable -- it is the model the scheduled RUN uses, never a
        planner model.
        """
        assert "planning" not in Schedule.__table__.columns

        with pytest.raises(TypeError, match="planning"):
            Schedule(
                name="Legacy Planning Schedule",
                cron_expression="0 8 * * *",
                agents_yaml=[],
                tasks_yaml=[],
                planning=True,
            )

        schedule = Schedule(
            name="Run Model Schedule",
            cron_expression="0 8 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            model="gpt-4-turbo",
        )

        assert schedule.model == "gpt-4-turbo"
        assert not hasattr(schedule, "planning")


class TestScheduleFieldTypes:
    """Test cases for Schedule field types and constraints."""

    def test_schedule_field_existence(self):
        """Test that all expected fields exist."""
        schedule = Schedule(
            name="Field Test Schedule",
            cron_expression="0 15 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        # Check field existence
        assert hasattr(schedule, "id")
        assert hasattr(schedule, "name")
        assert hasattr(schedule, "cron_expression")
        assert hasattr(schedule, "agents_yaml")
        assert hasattr(schedule, "tasks_yaml")
        assert hasattr(schedule, "inputs")
        assert hasattr(schedule, "is_active")
        assert hasattr(schedule, "model")
        assert hasattr(schedule, "last_run_at")
        assert hasattr(schedule, "next_run_at")
        assert hasattr(schedule, "created_at")
        assert hasattr(schedule, "updated_at")
        assert hasattr(schedule, "group_id")
        assert hasattr(schedule, "created_by_email")

        # The planner was removed: `planning` must not come back as a column.
        assert not hasattr(schedule, "planning")
        assert "planning" not in Schedule.__table__.columns

    def test_schedule_string_fields(self):
        """Test string field types."""
        schedule = Schedule(
            name="String Fields Schedule",
            cron_expression="0 16 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            model="gpt-4",
            group_id="group_123",
            created_by_email="user@test.com",
        )

        assert isinstance(schedule.name, str)
        assert isinstance(schedule.cron_expression, str)
        assert isinstance(schedule.model, str)
        assert isinstance(schedule.group_id, str)
        assert isinstance(schedule.created_by_email, str)

    def test_schedule_json_fields(self):
        """Test JSON field types."""
        agents = [{"name": "agent1"}]
        tasks = [{"name": "task1"}]
        inputs = {"key": "value"}

        schedule = Schedule(
            name="JSON Fields Schedule",
            cron_expression="0 17 * * *",
            agents_yaml=agents,
            tasks_yaml=tasks,
            inputs=inputs,
        )

        assert isinstance(schedule.agents_yaml, list)
        assert isinstance(schedule.tasks_yaml, list)
        assert isinstance(schedule.inputs, dict)

    def test_schedule_boolean_fields(self):
        """Test boolean field types.

        ``is_active`` is the only boolean column left; ``planning`` was dropped
        with the CrewAI-style planner.
        """
        schedule = Schedule(
            name="Boolean Fields Schedule",
            cron_expression="0 18 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            is_active=True,
        )

        assert isinstance(schedule.is_active, bool)
        assert schedule.is_active is True
        assert not hasattr(schedule, "planning")

    def test_schedule_datetime_fields(self):
        """Test datetime field types."""
        last_run = datetime(2023, 1, 1, 10, 0, 0)
        next_run = datetime(2023, 1, 1, 11, 0, 0)

        schedule = Schedule(
            name="DateTime Fields Schedule",
            cron_expression="0 19 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            last_run_at=last_run,
            next_run_at=next_run,
        )

        assert isinstance(schedule.last_run_at, datetime)
        assert isinstance(schedule.next_run_at, datetime)
        assert isinstance(schedule.created_at, datetime)
        assert isinstance(schedule.updated_at, datetime)

    def test_schedule_nullable_fields(self):
        """Test nullable field behavior."""
        schedule = Schedule(
            name="Nullable Fields Schedule",
            cron_expression="0 20 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        # These fields should be nullable
        assert schedule.last_run_at is None
        assert schedule.next_run_at is None
        assert schedule.group_id is None
        assert schedule.created_by_email is None


class TestScheduleIndexes:
    """Test cases for Schedule table indexes."""

    def test_schedule_table_args_defined(self):
        """Test that table args with indexes are defined."""
        assert hasattr(Schedule, "__table_args__")
        assert Schedule.__table_args__ is not None

    def test_schedule_indexes_exist(self):
        """Test that expected indexes are defined."""
        table_args = Schedule.__table_args__

        index_names = [arg.name for arg in table_args if hasattr(arg, "name")]

        # Check that expected indexes exist
        expected_indexes = ["ix_schedule_group_id", "ix_schedule_created_by_email"]

        for expected_index in expected_indexes:
            assert expected_index in index_names
