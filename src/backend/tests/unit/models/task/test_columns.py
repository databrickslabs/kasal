"""Task model: table, columns, defaults, keys, uuid generation and constructor."""

from src.models.task import Task, generate_uuid


class TestTaskColumns:
    """Task table, columns, defaults, keys, uuid generation and constructor."""

    def test_task_table_name(self):
        """Test that the table name is correctly set."""
        # Act & Assert
        assert Task.__tablename__ == "tasks"

    def test_task_column_structure(self):
        """Test Task model column structure."""
        # Act
        columns = Task.__table__.columns

        # Assert - Check that all expected columns exist
        expected_columns = [
            "id",
            "name",
            "description",
            "agent_id",
            "expected_output",
            "tools",
            "async_execution",
            "context",
            "config",
            "group_id",
            "created_by_email",
            "output_json",
            "output_pydantic",
            "output_file",
            "output",
            "markdown",
            "callback",
            "human_input",
            "converter_cls",
            "guardrail",
            "created_at",
            "updated_at",
        ]
        for col_name in expected_columns:
            assert col_name in columns, f"Column {col_name} should exist in Task model"

    def test_task_column_types_and_constraints(self):
        """Test that columns have correct data types and constraints."""
        # Act
        columns = Task.__table__.columns

        # Assert
        # Primary key
        assert columns["id"].primary_key is True
        assert "VARCHAR" in str(columns["id"].type) or "STRING" in str(
            columns["id"].type
        )

        # Required string fields
        required_string_fields = ["name", "description", "expected_output"]
        for field in required_string_fields:
            assert columns[field].nullable is False
            assert "VARCHAR" in str(columns[field].type) or "STRING" in str(
                columns[field].type
            )

        # Optional string fields
        optional_string_fields = [
            "agent_id",
            "group_id",
            "created_by_email",
            "output_json",
            "output_pydantic",
            "output_file",
            "callback",
            "converter_cls",
            "guardrail",
        ]
        for field in optional_string_fields:
            assert columns[field].nullable is True
            assert "VARCHAR" in str(columns[field].type) or "STRING" in str(
                columns[field].type
            )

        # JSON fields
        json_fields = ["tools", "context", "config", "output"]
        for field in json_fields:
            assert "JSON" in str(columns[field].type)

        # Boolean fields
        boolean_fields = ["async_execution", "markdown", "human_input"]
        for field in boolean_fields:
            assert "BOOLEAN" in str(columns[field].type)

        # DateTime fields
        assert "DATETIME" in str(columns["created_at"].type)
        assert "DATETIME" in str(columns["updated_at"].type)

    def test_task_default_values(self):
        """Test Task model default values."""
        # Act
        columns = Task.__table__.columns

        # Assert
        assert columns["async_execution"].default.arg is False
        assert columns["markdown"].default.arg is False
        assert columns["human_input"].default.arg is False
        assert columns["created_at"].default is not None
        assert columns["updated_at"].default is not None
        assert columns["updated_at"].onupdate is not None

    def test_task_indexes(self):
        """Test that the model has the expected database indexes."""
        # Act
        columns = Task.__table__.columns

        # Assert
        assert columns["group_id"].index is True

    def test_task_foreign_keys(self):
        """Test Task model foreign key relationships."""
        # Act
        columns = Task.__table__.columns

        # Assert
        # agent_id should be a foreign key to agents.id
        agent_id_fks = [fk for fk in columns["agent_id"].foreign_keys]
        assert len(agent_id_fks) == 1
        assert str(agent_id_fks[0].column) == "agents.id"

    def test_generate_uuid_function(self):
        """Test the generate_uuid function."""
        # Act
        uuid1 = generate_uuid()
        uuid2 = generate_uuid()

        # Assert
        assert isinstance(uuid1, str)
        assert isinstance(uuid2, str)
        assert uuid1 != uuid2
        assert len(uuid1) == 36  # Standard UUID format length
        assert "-" in uuid1

    def test_task_init_basic(self):
        """Test Task initialization with basic parameters."""
        # Act - Create a real Task instance
        task = Task(
            name="Test Task",
            description="Test Description",
            expected_output="Test Output",
        )

        # Assert - Verify defaults are set correctly
        assert task.name == "Test Task"
        assert task.description == "Test Description"
        assert task.expected_output == "Test Output"
        assert task.id is not None  # UUID auto-generated
        assert task.tools == []
        assert task.context == []
        assert task.config == {}
        assert task.async_execution is False
        assert task.markdown is False
        assert task.human_input is False
        assert task.created_at is not None
        assert task.updated_at is not None

    def test_task_init_with_condition(self):
        """Test Task initialization with condition parameter."""
        # Act - Create task with condition
        condition_data = {
            "type": "dependent",
            "parameters": {"param1": "value1"},
            "dependent_task": "task_id_123",
        }
        task = Task(
            name="Conditional Task",
            description="A task with condition",
            expected_output="Output",
            condition=condition_data,
        )

        # Assert - Condition should be structured in config
        assert "condition" in task.config
        assert task.config["condition"]["type"] == "dependent"
        assert task.config["condition"]["parameters"] == {"param1": "value1"}
        assert task.config["condition"]["dependent_task"] == "task_id_123"

    def test_task_model_documentation(self):
        """Test Task model documentation."""
        # Act & Assert
        assert Task.__doc__ is not None
        assert "Task model representing a task" in Task.__doc__
        assert "group isolation" in Task.__doc__
