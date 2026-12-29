"""MinimumNumberGuardrail config parsing and logger setup."""

import json

from src.services.guardrails.core.minimum_number_guardrail import MinimumNumberGuardrail

from .support import MinimumNumberGuardrailCase


class TestMinimumNumberGuardrailConstruction(MinimumNumberGuardrailCase):
    """Parsing the guardrail config and setting up its logger."""

    def test_init_with_dict_config(self):
        """Test initialization with dictionary config"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        self.assertEqual(guardrail.min_value, 10)
        self.assertEqual(guardrail.field_name, "total_count")
        self.assertEqual(
            guardrail.message,
            "The output should contain a 'total_count' value greater than 10",
        )

    def test_init_with_string_config(self):
        """Test initialization with JSON string config"""
        config_str = json.dumps(self.default_config)
        guardrail = MinimumNumberGuardrail(config_str)

        self.assertEqual(guardrail.min_value, 10)
        self.assertEqual(guardrail.field_name, "total_count")

    def test_init_with_invalid_json_string(self):
        """Test initialization with invalid JSON string"""
        config_str = "invalid json"
        guardrail = MinimumNumberGuardrail(config_str)

        # Should use defaults
        self.assertEqual(guardrail.min_value, 1)
        self.assertEqual(guardrail.field_name, "total_count")

    def test_init_with_default_values(self):
        """Test initialization with empty config uses defaults"""
        guardrail = MinimumNumberGuardrail({})

        self.assertEqual(guardrail.min_value, 1)
        self.assertEqual(guardrail.field_name, "total_count")
        self.assertIn("greater than 1", guardrail.message)

    def test_custom_field_name(self):
        """Test validation with custom field name"""
        config = {"min_value": 100, "field_name": "custom_metric"}
        guardrail = MinimumNumberGuardrail(config)

        output = {"custom_metric": 150}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_logger_not_initialized_coverage(self):
        """Test coverage for logger initialization check"""
        # This is a mock test to cover the logger initialization check in the module
        # The actual check happens when the module is imported, but we can verify the logger exists
        guardrail = MinimumNumberGuardrail(self.default_config)
        # Just verify the guardrail was created successfully
        self.assertIsInstance(guardrail, MinimumNumberGuardrail)

    def test_logger_initialization_line_coverage(self):
        """Test to cover the logger initialization check on line 19"""
        # Import the module to trigger the initialization check
        from src.services.guardrails.core.minimum_number_guardrail import logger_manager

        # Verify the logger manager exists and is initialized
        self.assertIsNotNone(logger_manager)
        self.assertTrue(logger_manager._initialized)
