"""Agent date-awareness fields (inject_date, date_format) on write and round trip."""

from datetime import datetime

from src.schemas.agent import Agent, AgentBase, AgentUpdate


class TestAgentBaseDateAwareness:
    """Test cases for AgentBase date awareness fields (inject_date, date_format)."""

    def test_inject_date_default_true(self):
        """Test that inject_date defaults to True."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is True

    def test_inject_date_explicit_true(self):
        """Test setting inject_date explicitly to True."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": True,
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is True

    def test_inject_date_explicit_false(self):
        """Test setting inject_date explicitly to False."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": False,
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is False

    def test_inject_date_boolean_conversion_from_string(self):
        """Test inject_date boolean conversion from string."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": "true",
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is True

        agent_data["inject_date"] = "false"
        agent = AgentBase(**agent_data)
        assert agent.inject_date is False

    def test_inject_date_boolean_conversion_from_int(self):
        """Test inject_date boolean conversion from integer."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": 1,
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is True

        agent_data["inject_date"] = 0
        agent = AgentBase(**agent_data)
        assert agent.inject_date is False

    def test_date_format_default_none(self):
        """Test that date_format defaults to None."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
        }
        agent = AgentBase(**agent_data)
        assert agent.date_format is None

    def test_date_format_custom_iso(self):
        """Test date_format with ISO format string."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "date_format": "%Y-%m-%d",
        }
        agent = AgentBase(**agent_data)
        assert agent.date_format == "%Y-%m-%d"

    def test_date_format_custom_human_readable(self):
        """Test date_format with human-readable format string."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "date_format": "%B %d, %Y",
        }
        agent = AgentBase(**agent_data)
        assert agent.date_format == "%B %d, %Y"

    def test_date_format_custom_with_time(self):
        """Test date_format with datetime format string."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "date_format": "%Y-%m-%d %H:%M:%S",
        }
        agent = AgentBase(**agent_data)
        assert agent.date_format == "%Y-%m-%d %H:%M:%S"

    def test_date_format_empty_string(self):
        """Test date_format with empty string."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "date_format": "",
        }
        agent = AgentBase(**agent_data)
        assert agent.date_format == ""

    def test_date_format_various_formats(self):
        """Test date_format with various format strings."""
        formats = [
            "%d/%m/%Y",
            "%m-%d-%Y",
            "%d %b %Y",
            "%A, %B %d, %Y",
            "%Y%m%d",
            "%I:%M %p on %B %d",
        ]

        for fmt in formats:
            agent_data = {
                "role": "analyst",
                "goal": "Analyze data",
                "backstory": "Expert analyst",
                "date_format": fmt,
            }
            agent = AgentBase(**agent_data)
            assert agent.date_format == fmt

    def test_inject_date_and_date_format_together(self):
        """Test inject_date and date_format used together."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze time-sensitive data",
            "backstory": "Expert analyst with temporal awareness",
            "inject_date": True,
            "date_format": "%B %d, %Y",
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is True
        assert agent.date_format == "%B %d, %Y"

    def test_inject_date_false_with_date_format(self):
        """Test inject_date=False with date_format still set (no-op scenario)."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": False,
            "date_format": "%Y-%m-%d",
        }
        agent = AgentBase(**agent_data)
        assert agent.inject_date is False
        assert agent.date_format == "%Y-%m-%d"


class TestAgentUpdateDateAwareness:
    """Test cases for AgentUpdate date awareness fields (inject_date, date_format)."""

    def test_agent_update_inject_date_optional(self):
        """Test that inject_date is optional in AgentUpdate."""
        update = AgentUpdate()
        assert update.inject_date is None

    def test_agent_update_inject_date_true(self):
        """Test AgentUpdate with inject_date set to True."""
        update = AgentUpdate(inject_date=True)
        assert update.inject_date is True

    def test_agent_update_inject_date_false(self):
        """Test AgentUpdate with inject_date set to False."""
        update = AgentUpdate(inject_date=False)
        assert update.inject_date is False

    def test_agent_update_date_format_optional(self):
        """Test that date_format is optional in AgentUpdate."""
        update = AgentUpdate()
        assert update.date_format is None

    def test_agent_update_date_format_custom(self):
        """Test AgentUpdate with custom date_format."""
        update = AgentUpdate(date_format="%Y-%m-%d")
        assert update.date_format == "%Y-%m-%d"

    def test_agent_update_date_format_human_readable(self):
        """Test AgentUpdate with human-readable date_format."""
        update = AgentUpdate(date_format="%B %d, %Y")
        assert update.date_format == "%B %d, %Y"

    def test_agent_update_both_date_fields(self):
        """Test AgentUpdate with both inject_date and date_format."""
        update = AgentUpdate(inject_date=True, date_format="%A, %B %d, %Y")
        assert update.inject_date is True
        assert update.date_format == "%A, %B %d, %Y"

    def test_agent_update_date_fields_only(self):
        """Test AgentUpdate with only date awareness fields."""
        update_data = {"inject_date": False, "date_format": "%d/%m/%Y"}
        update = AgentUpdate(**update_data)
        assert update.inject_date is False
        assert update.date_format == "%d/%m/%Y"
        # Other fields should be None
        assert update.name is None
        assert update.role is None
        assert update.llm is None

    def test_agent_update_date_format_empty_string(self):
        """Test AgentUpdate with empty string date_format."""
        update = AgentUpdate(date_format="")
        assert update.date_format == ""


class TestDateAwarenessSerialization:
    """Test serialization and deserialization of date awareness fields."""

    def test_agent_base_model_dump_with_date_fields(self):
        """Test that model_dump includes inject_date and date_format."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": True,
            "date_format": "%B %d, %Y",
        }
        agent = AgentBase(**agent_data)
        dumped = agent.model_dump()

        assert "inject_date" in dumped
        assert "date_format" in dumped
        assert dumped["inject_date"] is True
        assert dumped["date_format"] == "%B %d, %Y"

    def test_agent_base_model_dump_with_defaults(self):
        """Test model_dump with default date awareness values."""
        agent_data = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
        }
        agent = AgentBase(**agent_data)
        dumped = agent.model_dump()

        assert dumped["inject_date"] is True
        assert dumped["date_format"] is None

    def test_agent_update_model_dump_exclude_unset(self):
        """Test AgentUpdate model_dump with exclude_unset for date fields."""
        update = AgentUpdate(inject_date=False)
        dumped = update.model_dump(exclude_unset=True)

        assert "inject_date" in dumped
        assert dumped["inject_date"] is False
        assert "date_format" not in dumped

    def test_agent_update_model_dump_include_none(self):
        """Test AgentUpdate model_dump includes None values for date fields."""
        update = AgentUpdate()
        dumped = update.model_dump()

        assert "inject_date" in dumped
        assert "date_format" in dumped
        assert dumped["inject_date"] is None
        assert dumped["date_format"] is None

    def test_agent_json_serialization(self):
        """Test JSON serialization of agent with date awareness fields."""
        now = datetime.now()
        agent_data = {
            "id": "json-test-agent",
            "name": "JSON Test Agent",
            "role": "tester",
            "goal": "Test JSON serialization",
            "backstory": "JSON expert",
            "inject_date": True,
            "date_format": "%A, %B %d, %Y",
            "created_at": now,
            "updated_at": now,
        }
        agent = Agent(**agent_data)
        json_str = agent.model_dump_json()

        assert '"inject_date":true' in json_str or '"inject_date": true' in json_str
        assert '"%A, %B %d, %Y"' in json_str

    def test_agent_from_dict_with_date_fields(self):
        """Test creating agent from dictionary with date awareness fields."""
        agent_dict = {
            "role": "analyst",
            "goal": "Analyze data",
            "backstory": "Expert analyst",
            "inject_date": False,
            "date_format": "%d/%m/%Y",
        }
        agent = AgentBase(**agent_dict)

        assert agent.inject_date is False
        assert agent.date_format == "%d/%m/%Y"
