"""Engine config schemas used together."""

from datetime import datetime

from src.schemas.engine_config import (
    EngineConfigCreate,
    EngineConfigListResponse,
    EngineConfigResponse,
    EngineConfigToggleUpdate,
    EngineConfigUpdate,
    EngineConfigValueUpdate,
    KasalFlowConfigUpdate,
)


class TestSchemaIntegration:
    """Integration tests for engine_config schema interactions."""

    def test_engine_config_lifecycle(self):
        """Test complete engine configuration lifecycle."""
        # Create config
        create_data = {
            "engine_name": "kasal",
            "engine_type": "workflow",
            "config_key": "flow_enabled",
            "config_value": "false",
            "description": "CrewAI flow feature toggle",
        }
        create_config = EngineConfigCreate(**create_data)

        # Update config value
        value_update = EngineConfigValueUpdate(config_value="true")

        # Toggle config enabled status
        toggle_update = EngineConfigToggleUpdate(enabled=True)

        # Full update
        full_update = EngineConfigUpdate(
            config_value="true", enabled=True, description="CrewAI flow feature enabled"
        )

        # Config response (simulating what would come from database)
        now = datetime.now()
        response_data = {
            "id": 1,
            "engine_name": create_config.engine_name,
            "engine_type": create_config.engine_type,
            "config_key": create_config.config_key,
            "config_value": full_update.config_value,  # Updated value
            "enabled": full_update.enabled,  # Updated enabled status
            "description": full_update.description,  # Updated description
            "created_at": now,
            "updated_at": now,
        }
        config_response = EngineConfigResponse(**response_data)

        # Verify lifecycle
        assert create_config.engine_name == "kasal"
        assert create_config.config_value == "false"  # Original value
        assert value_update.config_value == "true"
        assert toggle_update.enabled is True
        assert config_response.id == 1
        assert config_response.config_value == "true"  # From update
        assert config_response.enabled is True  # From update
        assert (
            config_response.description == "CrewAI flow feature enabled"
        )  # From update

    def test_engine_configuration_scenarios(self):
        """Test different engine configuration scenarios."""
        now = datetime.now()

        # Multiple engine configurations
        configs = [
            {
                "engine_name": "kasal",
                "engine_type": "workflow",
                "configs": [
                    {"key": "flow_enabled", "value": "true"},
                    {"key": "parallel_execution", "value": "false"},
                    {"key": "max_agents", "value": "10"},
                ],
            },
            {
                "engine_name": "databricks",
                "engine_type": "ai",
                "configs": [
                    {"key": "default_model", "value": "databricks-llama-4-maverick"},
                    {"key": "temperature", "value": "0.7"},
                    {"key": "max_tokens", "value": "1000"},
                ],
            },
            {
                "engine_name": "processor",
                "engine_type": "processing",
                "configs": [
                    {"key": "batch_size", "value": "100"},
                    {"key": "timeout_seconds", "value": "300"},
                    {"key": "retry_attempts", "value": "3"},
                ],
            },
        ]

        all_responses = []
        config_id = 1

        for engine in configs:
            for config in engine["configs"]:
                response_data = {
                    "id": config_id,
                    "engine_name": engine["engine_name"],
                    "engine_type": engine["engine_type"],
                    "config_key": config["key"],
                    "config_value": config["value"],
                    "enabled": True,
                    "description": f"{config['key']} configuration for {engine['engine_name']}",
                    "created_at": now,
                    "updated_at": now,
                }
                response = EngineConfigResponse(**response_data)
                all_responses.append(response)
                config_id += 1

        # Create list response
        list_response = EngineConfigListResponse(
            configs=all_responses, count=len(all_responses)
        )

        # Verify scenarios
        assert len(list_response.configs) == 9
        assert list_response.count == 9

        # Group by engine
        by_engine = {}
        for config in list_response.configs:
            if config.engine_name not in by_engine:
                by_engine[config.engine_name] = []
            by_engine[config.engine_name].append(config)

        assert len(by_engine["kasal"]) == 3
        assert len(by_engine["databricks"]) == 3
        assert len(by_engine["processor"]) == 3

        # Check specific configurations
        kasal_configs = by_engine["kasal"]
        flow_config = next(c for c in kasal_configs if c.config_key == "flow_enabled")
        assert flow_config.config_value == "true"

    def test_crewai_flow_configuration_workflow(self):
        """Test CrewAI flow configuration workflow."""
        # Initial flow disabled
        initial_config = EngineConfigResponse(
            id=1,
            engine_name="kasal",
            engine_type="workflow",
            config_key="flow_enabled",
            config_value="false",
            enabled=True,
            description="CrewAI flow feature",
            created_at=datetime.now(),
            updated_at=datetime.now(),
        )

        # Enable flow using specific CrewAI update
        flow_update = KasalFlowConfigUpdate(flow_enabled=True)

        # Updated config after flow enable
        updated_config = EngineConfigResponse(
            id=initial_config.id,
            engine_name=initial_config.engine_name,
            engine_type=initial_config.engine_type,
            config_key=initial_config.config_key,
            config_value="true",  # Updated by flow enable
            enabled=initial_config.enabled,
            description=initial_config.description,
            created_at=initial_config.created_at,
            updated_at=datetime.now(),  # Updated timestamp
        )

        # Verify flow workflow
        assert initial_config.config_value == "false"
        assert flow_update.flow_enabled is True
        assert updated_config.config_value == "true"
        assert updated_config.updated_at > initial_config.updated_at
        assert updated_config.engine_name == "kasal"
        assert updated_config.config_key == "flow_enabled"

    def test_engine_config_filtering_scenarios(self):
        """Test engine configuration filtering scenarios."""
        now = datetime.now()

        # Mixed configurations - enabled and disabled
        mixed_configs = [
            EngineConfigResponse(
                id=1,
                engine_name="kasal",
                engine_type="workflow",
                config_key="flow_enabled",
                config_value="true",
                enabled=True,
                created_at=now,
                updated_at=now,
            ),
            EngineConfigResponse(
                id=2,
                engine_name="kasal",
                engine_type="workflow",
                config_key="debug_mode",
                config_value="false",
                enabled=False,
                created_at=now,
                updated_at=now,
            ),
            EngineConfigResponse(
                id=3,
                engine_name="databricks",
                engine_type="ai",
                config_key="model_endpoint",
                config_value="llama-4",
                enabled=True,
                created_at=now,
                updated_at=now,
            ),
            EngineConfigResponse(
                id=4,
                engine_name="databricks",
                engine_type="ai",
                config_key="fallback_model",
                config_value="gpt-3.5",
                enabled=False,
                created_at=now,
                updated_at=now,
            ),
        ]

        list_response = EngineConfigListResponse(
            configs=mixed_configs, count=len(mixed_configs)
        )

        # Filter enabled configurations
        enabled_configs = [c for c in list_response.configs if c.enabled]
        disabled_configs = [c for c in list_response.configs if not c.enabled]

        assert len(enabled_configs) == 2
        assert len(disabled_configs) == 2

        # Filter by engine type
        workflow_configs = [
            c for c in list_response.configs if c.engine_type == "workflow"
        ]
        ai_configs = [c for c in list_response.configs if c.engine_type == "ai"]

        assert len(workflow_configs) == 2
        assert len(ai_configs) == 2

        # Filter by engine name
        kasal_configs = [c for c in list_response.configs if c.engine_name == "kasal"]
        databricks_configs = [
            c for c in list_response.configs if c.engine_name == "databricks"
        ]

        assert len(kasal_configs) == 2
        assert len(databricks_configs) == 2

        # Complex filtering - enabled CrewAI configs
        enabled_crewai = [
            c for c in list_response.configs if c.engine_name == "kasal" and c.enabled
        ]
        assert len(enabled_crewai) == 1
        assert enabled_crewai[0].config_key == "flow_enabled"
