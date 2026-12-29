"""Agent model: date awareness settings."""

from src.models.agent import Agent


class TestAgentDateAwareness:
    """Test cases for Agent date awareness settings (CrewAI 1.9+)."""

    def test_inject_date_column_exists(self):
        """Test that Agent model has inject_date column."""
        # Act
        columns = Agent.__table__.columns

        # Assert
        assert "inject_date" in columns
        assert "BOOLEAN" in str(columns["inject_date"].type)

    def test_inject_date_default_is_true(self):
        """Test that inject_date column has default=True."""
        # Act
        inject_date_column = Agent.__table__.columns["inject_date"]

        # Assert
        assert inject_date_column.default is not None
        assert inject_date_column.default.arg is True

    def test_date_format_column_exists(self):
        """Test that Agent model has date_format column."""
        # Act
        columns = Agent.__table__.columns

        # Assert
        assert "date_format" in columns
        assert "VARCHAR" in str(columns["date_format"].type) or "STRING" in str(
            columns["date_format"].type
        )

    def test_date_format_column_is_nullable(self):
        """Test that date_format column is nullable."""
        # Act
        date_format_column = Agent.__table__.columns["date_format"]

        # Assert
        assert date_format_column.nullable is True

    def test_agent_creation_with_inject_date_true(self):
        """Test creating an Agent with inject_date=True."""
        # Arrange & Act
        agent = Agent(
            name="Date Aware Agent",
            role="Time Keeper",
            goal="Demonstrate date awareness",
            inject_date=True,
        )

        # Assert
        assert agent.inject_date is True

    def test_agent_creation_with_inject_date_false(self):
        """Test creating an Agent with inject_date=False."""
        # Arrange & Act
        agent = Agent(
            name="Timeless Agent",
            role="Static Assistant",
            goal="Work without date context",
            inject_date=False,
        )

        # Assert
        assert agent.inject_date is False

    def test_agent_creation_with_custom_date_format(self):
        """Test creating an Agent with custom date_format."""
        # Arrange
        custom_formats = [
            "%B %d, %Y",  # e.g., "January 01, 2024"
            "%Y-%m-%d",  # e.g., "2024-01-01"
            "%d/%m/%Y",  # e.g., "01/01/2024"
            "%A, %B %d, %Y",  # e.g., "Monday, January 01, 2024"
            "%Y%m%d",  # e.g., "20240101"
            "%m/%d/%Y %H:%M:%S",  # e.g., "01/01/2024 12:00:00"
        ]

        for date_format in custom_formats:
            # Act
            agent = Agent(
                name=f"Agent with format {date_format}",
                role="Date Formatter",
                goal="Use custom date format",
                inject_date=True,
                date_format=date_format,
            )

            # Assert
            assert agent.date_format == date_format
            assert agent.inject_date is True

    def test_agent_date_format_can_be_null(self):
        """Test that date_format can be null."""
        # Arrange & Act
        agent = Agent(
            name="Default Format Agent",
            role="Standard Assistant",
            goal="Use default date format",
            inject_date=True,
            date_format=None,
        )

        # Assert
        assert agent.date_format is None
        assert agent.inject_date is True

    def test_agent_date_format_not_provided(self):
        """Test agent when date_format is not provided at all."""
        # Arrange & Act
        agent = Agent(
            name="No Format Specified Agent",
            role="Basic Assistant",
            goal="Date format not specified",
        )

        # Assert
        assert agent.date_format is None

    def test_agent_inject_date_and_date_format_combination(self):
        """Test various combinations of inject_date and date_format."""
        # Test 1: inject_date=True with custom format
        agent1 = Agent(
            name="Agent 1",
            role="Role 1",
            goal="Goal 1",
            inject_date=True,
            date_format="%Y-%m-%d",
        )
        assert agent1.inject_date is True
        assert agent1.date_format == "%Y-%m-%d"

        # Test 2: inject_date=True with no format (uses default)
        agent2 = Agent(
            name="Agent 2",
            role="Role 2",
            goal="Goal 2",
            inject_date=True,
            date_format=None,
        )
        assert agent2.inject_date is True
        assert agent2.date_format is None

        # Test 3: inject_date=False with format (format ignored in practice)
        agent3 = Agent(
            name="Agent 3",
            role="Role 3",
            goal="Goal 3",
            inject_date=False,
            date_format="%B %d, %Y",
        )
        assert agent3.inject_date is False
        assert agent3.date_format == "%B %d, %Y"  # Still stored even if not used

        # Test 4: inject_date=False with no format
        agent4 = Agent(
            name="Agent 4",
            role="Role 4",
            goal="Goal 4",
            inject_date=False,
            date_format=None,
        )
        assert agent4.inject_date is False
        assert agent4.date_format is None

    def test_agent_date_awareness_with_all_fields(self):
        """Test Agent with date awareness fields alongside all other fields."""
        # Arrange
        agent = Agent(
            name="Complete Agent",
            role="Full Featured Assistant",
            goal="Demonstrate all agent capabilities including date awareness",
            backstory="A comprehensive agent with all features enabled",
            group_id="test-group",
            created_by_email="test@example.com",
            llm="gpt-4",
            tools=["web_search", "calculator"],
            max_iter=30,
            verbose=True,
            allow_delegation=True,
            memory=True,
            allow_code_execution=True,
            code_execution_mode="safe",
            inject_date=True,
            date_format="%B %d, %Y",
        )

        # Assert date awareness fields
        assert agent.inject_date is True
        assert agent.date_format == "%B %d, %Y"

        # Assert other fields still work correctly
        assert agent.name == "Complete Agent"
        assert agent.verbose is True
        assert agent.allow_delegation is True
        assert "web_search" in agent.tools

    def test_agent_date_format_empty_string(self):
        """Test Agent with empty string date_format."""
        # Arrange & Act
        agent = Agent(
            name="Empty Format Agent",
            role="Test Assistant",
            goal="Test empty date format",
            inject_date=True,
            date_format="",
        )

        # Assert
        assert agent.date_format == ""

    def test_agent_date_format_special_characters(self):
        """Test Agent with date_format containing special characters."""
        # Arrange
        special_formats = [
            "%Y-%m-%dT%H:%M:%S%z",  # ISO 8601 with timezone
            "%d.%m.%Y",  # European style with dots
            "%Y/%m/%d",  # Japanese style
            "Today is %A, %B %d",  # With text
        ]

        for date_format in special_formats:
            # Act
            agent = Agent(
                name="Special Format Agent",
                role="Format Tester",
                goal="Test special format characters",
                inject_date=True,
                date_format=date_format,
            )

            # Assert
            assert agent.date_format == date_format

    def test_agent_date_awareness_use_case_scheduling(self):
        """Test Agent configured for scheduling use case with date awareness."""
        # Arrange & Act
        scheduling_agent = Agent(
            name="Scheduling Agent",
            role="Meeting Coordinator",
            goal="Schedule meetings and manage calendars with accurate date awareness",
            backstory="An efficient assistant that helps coordinate schedules",
            tools=["calendar_access", "email_sender"],
            inject_date=True,
            date_format="%A, %B %d, %Y",  # Full weekday and date for clarity
            max_iter=20,
            verbose=True,
        )

        # Assert
        assert scheduling_agent.inject_date is True
        assert scheduling_agent.date_format == "%A, %B %d, %Y"
        assert "calendar_access" in scheduling_agent.tools

    def test_agent_date_awareness_use_case_reporting(self):
        """Test Agent configured for reporting use case with date awareness."""
        # Arrange & Act
        reporting_agent = Agent(
            name="Report Generator",
            role="Business Analyst",
            goal="Generate reports with accurate timestamps",
            backstory="Analyst that produces time-sensitive business reports",
            tools=["data_analysis", "report_generator"],
            inject_date=True,
            date_format="%Y-%m-%d",  # ISO format for reports
            verbose=False,
        )

        # Assert
        assert reporting_agent.inject_date is True
        assert reporting_agent.date_format == "%Y-%m-%d"

    def test_agent_date_awareness_disabled_for_static_tasks(self):
        """Test Agent with date awareness disabled for static/timeless tasks."""
        # Arrange & Act
        static_agent = Agent(
            name="Documentation Agent",
            role="Technical Writer",
            goal="Write timeless documentation that does not require date context",
            backstory="Technical writer focused on evergreen content",
            tools=["text_editor"],
            inject_date=False,
            date_format=None,
        )

        # Assert
        assert static_agent.inject_date is False
        assert static_agent.date_format is None
