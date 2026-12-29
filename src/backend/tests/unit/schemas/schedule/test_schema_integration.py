"""Schedule schemas used together."""

from datetime import datetime

from src.schemas.schedule import (
    CrewConfig,
    ScheduleCreate,
    ScheduleCreateFromExecution,
    ScheduleListResponse,
    ScheduleResponse,
    ScheduleUpdate,
    ToggleResponse,
)


class TestSchemaIntegration:
    """Integration tests for schedule schema interactions."""

    def test_schedule_creation_workflow(self):
        """Test complete schedule creation workflow."""
        # Create schedule
        create_data = {
            "name": "workflow-schedule",
            "cron_expression": "0 8 * * MON-FRI",
            "agents_yaml": {
                "researcher": {"role": "research_agent", "goal": "research topics"},
                "writer": {"role": "content_writer", "goal": "write articles"},
            },
            "tasks_yaml": {
                "research": {
                    "description": "research latest trends",
                    "agent": "researcher",
                },
                "writing": {
                    "description": "write article based on research",
                    "agent": "writer",
                },
            },
            "inputs": {"topic": "AI trends", "length": "2000 words"},
            "model": "gpt-4",
        }
        create_schedule = ScheduleCreate(**create_data)

        # Update schedule
        update_data = {
            "name": "updated-workflow-schedule",
            "cron_expression": "0 9 * * MON-FRI",
            "agents_yaml": create_data["agents_yaml"],
            "tasks_yaml": create_data["tasks_yaml"],
            "is_active": False,
            "model": "claude-3",
        }
        update_schedule = ScheduleUpdate(**update_data)

        # Simulate database entity
        now = datetime.now()
        next_run = datetime(2023, 12, 25, 9, 0, 0)

        db_data = {
            "id": 1,
            "name": update_data["name"],
            "cron_expression": update_data["cron_expression"],
            "agents_yaml": create_schedule.agents_yaml,
            "tasks_yaml": create_schedule.tasks_yaml,
            "inputs": create_schedule.inputs,
            "is_active": update_data["is_active"],
            "model": update_data["model"],
            "next_run_at": next_run,
            "created_at": now,
            "updated_at": now,
        }
        schedule_response = ScheduleResponse(**db_data)

        # Toggle response
        toggle_response = ToggleResponse(**db_data)

        # Verify the complete workflow
        assert create_schedule.name == "workflow-schedule"
        assert create_schedule.model == "gpt-4"
        assert update_schedule.name == "updated-workflow-schedule"
        assert update_schedule.is_active is False
        assert schedule_response.id == 1
        assert schedule_response.name == "updated-workflow-schedule"
        assert schedule_response.is_active is False
        assert schedule_response.model == "claude-3"
        assert schedule_response.next_run_at == next_run
        assert toggle_response.id == 1

    def test_schedule_from_execution_workflow(self):
        """Test schedule creation from execution workflow."""
        # Create from execution
        from_execution_data = {
            "name": "execution-based-schedule",
            "cron_expression": "0 14 * * *",
            "execution_id": 789,
            "is_active": True,
        }
        from_execution_schedule = ScheduleCreateFromExecution(**from_execution_data)

        # Simulate conversion to full schedule response
        now = datetime.now()
        response_data = {
            "id": 2,
            "name": from_execution_schedule.name,
            "cron_expression": from_execution_schedule.cron_expression,
            "agents_yaml": {
                "execution_agent": {"role": "executor"}
            },  # Would come from execution
            "tasks_yaml": {
                "execution_task": {"description": "execute task"}
            },  # Would come from execution
            "is_active": from_execution_schedule.is_active,
            "created_at": now,
            "updated_at": now,
        }
        schedule_response = ScheduleResponse(**response_data)

        # Verify workflow
        assert from_execution_schedule.execution_id == 789
        assert from_execution_schedule.is_active is True
        assert schedule_response.id == 2
        assert schedule_response.name == "execution-based-schedule"
        assert schedule_response.is_active is True

    def test_crew_config_integration(self):
        """Test CrewConfig integration with schedule schemas."""
        # Create crew config
        crew_config = CrewConfig(
            agents_yaml={
                "data_analyst": {
                    "role": "Senior Data Analyst",
                    "goal": "Analyze business data and provide insights",
                    "backstory": "Expert in data analysis with 10 years experience",
                },
                "report_writer": {
                    "role": "Business Report Writer",
                    "goal": "Create comprehensive business reports",
                    "backstory": "Professional writer specializing in business communication",
                },
            },
            tasks_yaml={
                "data_analysis": {
                    "description": "Analyze the provided dataset for trends and insights",
                    "agent": "data_analyst",
                    "expected_output": "Data analysis report with key findings",
                },
                "report_creation": {
                    "description": "Create a business report based on the analysis",
                    "agent": "report_writer",
                    "expected_output": "Professional business report",
                },
            },
            inputs={"data_source": "quarterly_sales", "format": "executive_summary"},
            model="gpt-4",
        )

        # Use crew config in schedule
        schedule_data = {
            "name": "business-analysis-schedule",
            "cron_expression": "0 6 1 * *",  # First day of every month at 6 AM
            "agents_yaml": crew_config.agents_yaml,
            "tasks_yaml": crew_config.tasks_yaml,
            "inputs": crew_config.inputs,
            "model": crew_config.model,
        }
        schedule = ScheduleCreate(**schedule_data)

        # Verify integration
        assert len(schedule.agents_yaml) == 2
        assert len(schedule.tasks_yaml) == 2
        assert schedule.inputs["data_source"] == "quarterly_sales"
        assert schedule.model == "gpt-4"
        assert "data_analyst" in schedule.agents_yaml
        assert "report_writer" in schedule.agents_yaml
        assert schedule.tasks_yaml["data_analysis"]["agent"] == "data_analyst"
        assert schedule.tasks_yaml["report_creation"]["agent"] == "report_writer"

    def test_schedule_list_management(self):
        """Test schedule list management workflow."""
        now = datetime.now()

        # Create multiple schedules
        schedules = []
        for i in range(3):
            schedule_data = {
                "id": i + 1,
                "name": f"schedule-{i + 1}",
                "cron_expression": f"0 {8 + i} * * *",
                "agents_yaml": {f"agent{i + 1}": {"role": f"role{i + 1}"}},
                "tasks_yaml": {f"task{i + 1}": {"description": f"task {i + 1}"}},
                "is_active": i % 2 == 0,  # Alternate active/inactive
                "created_at": now,
                "updated_at": now,
            }
            schedules.append(ScheduleResponse(**schedule_data))

        # Create list response
        list_response = ScheduleListResponse(schedules=schedules, count=len(schedules))

        # Verify list management
        assert list_response.count == 3
        assert len(list_response.schedules) == 3
        assert list_response.schedules[0].name == "schedule-1"
        assert list_response.schedules[0].is_active is True
        assert list_response.schedules[1].is_active is False
        assert list_response.schedules[2].is_active is True

        # Test filtering active schedules
        active_schedules = [s for s in list_response.schedules if s.is_active]
        assert len(active_schedules) == 2
        assert active_schedules[0].name == "schedule-1"
        assert active_schedules[1].name == "schedule-3"
