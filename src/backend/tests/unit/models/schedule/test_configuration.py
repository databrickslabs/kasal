"""Schedule model: cron expressions, agents and tasks, inputs and configuration."""

from src.models.schedule import Schedule
from src.utils.model_config import DEFAULT_ENGINE_MODEL


class TestScheduleCronExpressions:
    """Test cases for Schedule cron expressions."""

    def test_schedule_daily_cron(self):
        """Test Schedule with daily cron expression."""
        schedule = Schedule(
            name="Daily Schedule",
            cron_expression="0 9 * * *",  # Every day at 9 AM
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.cron_expression == "0 9 * * *"

    def test_schedule_weekly_cron(self):
        """Test Schedule with weekly cron expression."""
        schedule = Schedule(
            name="Weekly Schedule",
            cron_expression="0 10 * * MON",  # Every Monday at 10 AM
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.cron_expression == "0 10 * * MON"

    def test_schedule_monthly_cron(self):
        """Test Schedule with monthly cron expression."""
        schedule = Schedule(
            name="Monthly Schedule",
            cron_expression="0 0 1 * *",  # First day of every month at midnight
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.cron_expression == "0 0 1 * *"

    def test_schedule_complex_cron(self):
        """Test Schedule with complex cron expression."""
        schedule = Schedule(
            name="Complex Schedule",
            cron_expression="30 14 * * MON,WED,FRI",  # 2:30 PM on Mon, Wed, Fri
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.cron_expression == "30 14 * * MON,WED,FRI"

    def test_schedule_hourly_cron(self):
        """Test Schedule with hourly cron expression."""
        schedule = Schedule(
            name="Hourly Schedule",
            cron_expression="0 * * * *",  # Every hour
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.cron_expression == "0 * * * *"


class TestScheduleAgentsAndTasks:
    """Test cases for Schedule agents and tasks configuration."""

    def test_schedule_simple_agents_config(self):
        """Test Schedule with simple agents configuration."""
        agents_config = [
            {"name": "data_analyst", "role": "Data Analyst"},
            {"name": "reporter", "role": "Report Generator"},
        ]

        schedule = Schedule(
            name="Simple Agents Schedule",
            cron_expression="0 9 * * *",
            agents_yaml=agents_config,
            tasks_yaml=[],
        )

        assert len(schedule.agents_yaml) == 2
        assert schedule.agents_yaml[0]["name"] == "data_analyst"
        assert schedule.agents_yaml[1]["role"] == "Report Generator"

    def test_schedule_complex_agents_config(self):
        """Test Schedule with complex agents configuration."""
        agents_config = [
            {
                "name": "senior_analyst",
                "role": "Senior Data Analyst",
                "goal": "Analyze complex datasets and identify trends",
                "backstory": "Expert with 10+ years in data analysis",
                "tools": ["sql_query", "python_analysis", "visualization"],
                "llm": "gpt-4",
                "max_iter": 5,
                "memory": True,
                "verbose": True,
            }
        ]

        schedule = Schedule(
            name="Complex Agents Schedule",
            cron_expression="0 8 * * *",
            agents_yaml=agents_config,
            tasks_yaml=[],
        )

        agent = schedule.agents_yaml[0]
        assert agent["name"] == "senior_analyst"
        assert agent["goal"] == "Analyze complex datasets and identify trends"
        assert "sql_query" in agent["tools"]
        assert agent["max_iter"] == 5
        assert agent["memory"] is True

    def test_schedule_simple_tasks_config(self):
        """Test Schedule with simple tasks configuration."""
        tasks_config = [
            {"name": "extract_data", "description": "Extract data from source"},
            {"name": "analyze_data", "description": "Analyze extracted data"},
        ]

        schedule = Schedule(
            name="Simple Tasks Schedule",
            cron_expression="0 10 * * *",
            agents_yaml=[],
            tasks_yaml=tasks_config,
        )

        assert len(schedule.tasks_yaml) == 2
        assert schedule.tasks_yaml[0]["name"] == "extract_data"
        assert schedule.tasks_yaml[1]["description"] == "Analyze extracted data"

    def test_schedule_complex_tasks_config(self):
        """Test Schedule with complex tasks configuration."""
        tasks_config = [
            {
                "name": "comprehensive_analysis",
                "description": "Perform comprehensive data analysis with reporting",
                "expected_output": "Detailed analysis report with visualizations",
                "agent": "senior_analyst",
                "tools": ["sql_query", "python_analysis"],
                "async_execution": False,
                "context": ["previous_reports", "data_dictionary"],
                "output_file": "analysis_report.pdf",
                "human_input": False,
            }
        ]

        schedule = Schedule(
            name="Complex Tasks Schedule",
            cron_expression="0 7 * * *",
            agents_yaml=[],
            tasks_yaml=tasks_config,
        )

        task = schedule.tasks_yaml[0]
        assert task["name"] == "comprehensive_analysis"
        assert task["expected_output"] == "Detailed analysis report with visualizations"
        assert task["agent"] == "senior_analyst"
        assert task["async_execution"] is False
        assert "previous_reports" in task["context"]

    def test_schedule_empty_agents_and_tasks(self):
        """Test Schedule with empty agents and tasks."""
        schedule = Schedule(
            name="Empty Schedule",
            cron_expression="0 0 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        assert schedule.agents_yaml == []
        assert schedule.tasks_yaml == []
        assert len(schedule.agents_yaml) == 0
        assert len(schedule.tasks_yaml) == 0


class TestScheduleInputsAndConfiguration:
    """Test cases for Schedule inputs and configuration."""

    def test_schedule_simple_inputs(self):
        """Test Schedule with simple inputs."""
        inputs = {"source": "database", "format": "json"}

        schedule = Schedule(
            name="Simple Inputs Schedule",
            cron_expression="0 11 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            inputs=inputs,
        )

        assert schedule.inputs == inputs
        assert schedule.inputs["source"] == "database"
        assert schedule.inputs["format"] == "json"

    def test_schedule_complex_inputs(self):
        """Test Schedule with complex inputs."""
        inputs = {
            "data_sources": [
                {"type": "database", "connection": "postgres://..."},
                {"type": "api", "endpoint": "https://api.example.com"},
            ],
            "parameters": {
                "date_range": "last_30_days",
                "filters": ["active_users", "premium_accounts"],
                "output_format": "detailed_report",
            },
            "notifications": {"email": ["admin@company.com"], "slack": "#data-team"},
        }

        schedule = Schedule(
            name="Complex Inputs Schedule",
            cron_expression="0 6 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            inputs=inputs,
        )

        assert len(schedule.inputs["data_sources"]) == 2
        assert schedule.inputs["parameters"]["date_range"] == "last_30_days"
        assert "admin@company.com" in schedule.inputs["notifications"]["email"]

    def test_schedule_model_configurations(self):
        """Test Schedule with different model configurations."""
        models = ["gpt-3.5-turbo", "gpt-4", "gpt-4-turbo", "gpt-4o-mini"]

        for model in models:
            schedule = Schedule(
                name=f"Schedule with {model}",
                cron_expression="0 12 * * *",
                agents_yaml=[],
                tasks_yaml=[],
                model=model,
            )

            assert schedule.model == model

    def test_schedule_run_model_is_not_a_planner_model(self):
        """Regression: ``model`` configures the scheduled RUN, and is the only
        model knob left now that the planner (and ``planning`` column) is gone.

        Formerly ``test_schedule_planning_configurations``, which asserted the
        planning flag round-tripped in both states.
        """
        assert "planning" not in Schedule.__table__.columns

        default_model = Schedule(
            name="Default Model Schedule",
            cron_expression="0 13 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        explicit_model = Schedule(
            name="Explicit Model Schedule",
            cron_expression="0 14 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            model="gpt-4",
        )

        assert default_model.model == DEFAULT_ENGINE_MODEL
        assert explicit_model.model == "gpt-4"
        assert not hasattr(default_model, "planning")
        assert not hasattr(explicit_model, "planning")
