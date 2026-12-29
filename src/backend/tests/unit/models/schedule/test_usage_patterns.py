"""Schedule model: common usage patterns."""

from datetime import datetime

from src.models.schedule import Schedule


class TestScheduleUsagePatterns:
    """Test cases for common Schedule usage patterns."""

    def test_schedule_workflow_automation(self):
        """Test Schedule for workflow automation."""
        workflow_schedule = Schedule(
            name="Daily ETL Workflow",
            cron_expression="0 2 * * *",  # 2 AM daily
            agents_yaml=[
                {
                    "name": "etl_agent",
                    "role": "ETL Specialist",
                    "tools": ["sql_query", "data_transformation", "file_writer"],
                }
            ],
            tasks_yaml=[
                {
                    "name": "extract_data",
                    "description": "Extract data from source systems",
                    "agent": "etl_agent",
                },
                {
                    "name": "transform_data",
                    "description": "Transform and clean data",
                    "agent": "etl_agent",
                },
                {
                    "name": "load_data",
                    "description": "Load data into warehouse",
                    "agent": "etl_agent",
                },
            ],
            inputs={"source_db": "production", "target_db": "warehouse"},
            is_active=True,
        )

        assert workflow_schedule.name == "Daily ETL Workflow"
        assert len(workflow_schedule.tasks_yaml) == 3
        assert workflow_schedule.inputs["source_db"] == "production"
        assert workflow_schedule.is_active is True

    def test_schedule_group_isolation(self):
        """Test Schedule group isolation pattern."""
        # Team A schedule
        team_a_schedule = Schedule(
            name="Team A Daily Reports",
            cron_expression="0 9 * * MON-FRI",
            agents_yaml=[{"name": "team_a_reporter"}],
            tasks_yaml=[{"name": "generate_team_a_report"}],
            group_id="team_a",
            created_by_email="lead@teama.com",
        )

        # Team B schedule
        team_b_schedule = Schedule(
            name="Team B Weekly Analysis",
            cron_expression="0 8 * * MON",
            agents_yaml=[{"name": "team_b_analyst"}],
            tasks_yaml=[{"name": "weekly_analysis"}],
            group_id="team_b",
            created_by_email="manager@teamb.com",
        )

        # Verify group isolation
        assert team_a_schedule.group_id == "team_a"
        assert team_a_schedule.created_by_email == "lead@teama.com"
        assert team_b_schedule.group_id == "team_b"
        assert team_b_schedule.created_by_email == "manager@teamb.com"

    def test_schedule_execution_tracking(self):
        """Test Schedule execution tracking."""
        last_execution = datetime(2023, 1, 1, 9, 0, 0)
        next_execution = datetime(2023, 1, 2, 9, 0, 0)

        schedule = Schedule(
            name="Tracked Schedule",
            cron_expression="0 9 * * *",
            agents_yaml=[{"name": "tracking_agent"}],
            tasks_yaml=[{"name": "tracked_task"}],
            last_run_at=last_execution,
            next_run_at=next_execution,
        )

        assert schedule.last_run_at == last_execution
        assert schedule.next_run_at == next_execution

        # Simulate execution update
        new_last_run = datetime(2023, 1, 2, 9, 0, 0)
        new_next_run = datetime(2023, 1, 3, 9, 0, 0)

        schedule.last_run_at = new_last_run
        schedule.next_run_at = new_next_run

        assert schedule.last_run_at == new_last_run
        assert schedule.next_run_at == new_next_run

    def test_schedule_active_inactive_management(self):
        """Test Schedule active/inactive management."""
        # Active schedule
        active_schedule = Schedule(
            name="Active Schedule",
            cron_expression="0 10 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            is_active=True,
        )

        # Inactive schedule
        inactive_schedule = Schedule(
            name="Inactive Schedule",
            cron_expression="0 11 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            is_active=False,
        )

        assert active_schedule.is_active is True
        assert inactive_schedule.is_active is False

        # Toggle activation
        active_schedule.is_active = False
        inactive_schedule.is_active = True

        assert active_schedule.is_active is False
        assert inactive_schedule.is_active is True

    def test_schedule_migration_compatibility(self):
        """Test Schedule migration compatibility between tenant and group fields."""
        # Schedule without group assignment
        tenant_schedule = Schedule(
            name="Unassigned Schedule",
            cron_expression="0 12 * * *",
            agents_yaml=[],
            tasks_yaml=[],
        )

        # New group-based schedule
        group_schedule = Schedule(
            name="New Group Schedule",
            cron_expression="0 13 * * *",
            agents_yaml=[],
            tasks_yaml=[],
            group_id="group_456",
            created_by_email="user@group.com",
        )

        # Verify group-based scheduling
        assert tenant_schedule.group_id is None

        assert group_schedule.group_id == "group_456"

    def test_schedule_agent_driven_planning_workflow(self):
        """A crew whose own AGENTS do the planning still schedules fine.

        Formerly ``test_schedule_planning_workflow``, which set the removed
        ``planning`` column. Planning as a *domain concern* now lives entirely
        in the crew's agents/tasks/inputs -- there is no engine-level planner
        flag on the schedule row.
        """
        planning_schedule = Schedule(
            name="Planner Agent Workflow",
            cron_expression="0 7 * * *",
            agents_yaml=[
                {
                    "name": "planner_agent",
                    "role": "Workflow Planner",
                    "tools": ["planning_tool", "analysis_tool"],
                }
            ],
            tasks_yaml=[
                {
                    "name": "plan_workflow",
                    "description": "Create execution plan for workflow",
                }
            ],
            model="gpt-4-turbo",
            inputs={
                "planning_horizon": "1_week",
                "constraints": ["budget", "resources"],
            },
        )

        assert planning_schedule.agents_yaml[0]["role"] == "Workflow Planner"
        assert planning_schedule.model == "gpt-4-turbo"
        assert planning_schedule.inputs["planning_horizon"] == "1_week"
        assert "budget" in planning_schedule.inputs["constraints"]
        assert not hasattr(planning_schedule, "planning")
