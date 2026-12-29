"""MinimumNumberGuardrail.validate on dicts, JSON strings, text and unsupported outputs."""

import json
from unittest.mock import MagicMock, patch

from src.services.execution.runtime import TaskOutput
from src.services.guardrails.core.minimum_number_guardrail import MinimumNumberGuardrail

from .support import MinimumNumberGuardrailCase


class TestMinimumNumberGuardrailValidate(MinimumNumberGuardrailCase):
    """validate() on dicts, JSON strings, text and unsupported outputs."""

    def test_validate_with_valid_dict_input(self):
        """Test validation with dictionary input that passes"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"total_count": 15}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_invalid_dict_input(self):
        """Test validation with dictionary input that fails"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"total_count": 5}
        result = guardrail.validate(output)

        self.assertFalse(result["valid"])
        self.assertIn("greater than 10", result["feedback"])

    def test_validate_with_missing_field(self):
        """Test validation when field is missing"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"other_field": 20}
        result = guardrail.validate(output)

        self.assertFalse(result["valid"])
        self.assertIn("No total_count found", result["feedback"])

    def test_validate_with_nested_dict(self):
        """Test validation with nested dictionary structure"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"metadata": {"total_count": 15}}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_json_string(self):
        """Test validation with JSON string input"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = '{"total_count": 15}'
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_text_containing_number(self):
        """Test validation extracting number from text"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = "The search found total_count: 15 results"
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_non_numeric_value(self):
        """Test validation with non-numeric value"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"total_count": "not a number"}
        result = guardrail.validate(output)

        self.assertFalse(result["valid"])
        self.assertIn("not a valid number", result["feedback"])

    def test_validate_with_string_number(self):
        """Test validation with string representation of number"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"total_count": "15"}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_float_value(self):
        """Test validation with float value"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        output = {"total_count": 15.5}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_linkup_search_tool_output(self):
        """Test validation with Linkup Search Tool output format"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock TaskOutput object with Linkup Search Tool format
        task_output = MagicMock(spec=TaskOutput)
        task_output.results = ["result1", "result2", "result3"] * 5  # 15 results
        task_output.source = "Linkup Search Tool"

        result = guardrail.validate(task_output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_linkup_search_tool_insufficient_results(self):
        """Test validation with Linkup Search Tool with insufficient results"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock TaskOutput object with Linkup Search Tool format
        task_output = MagicMock(spec=TaskOutput)
        task_output.results = ["result1", "result2", "result3"]  # Only 3 results
        task_output.source = "Linkup Search Tool"

        result = guardrail.validate(task_output)

        self.assertFalse(result["valid"])
        self.assertIn("Found 3 results", result["feedback"])
        self.assertIn("at least 11 are required", result["feedback"])

    def test_validate_with_results_list_fallback(self):
        """Test validation counting results when no total_count found"""
        config = {"min_value": 5, "field_name": "count"}
        guardrail = MinimumNumberGuardrail(config)

        output = {"results": ["item1", "item2", "item3", "item4", "item5", "item6"]}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_alternative_count_fields(self):
        """Test validation with alternative count field names"""
        config = {"min_value": 10, "field_name": "total_count"}
        guardrail = MinimumNumberGuardrail(config)

        # Test with 'count' instead of 'total_count'
        output = {"count": 15}
        result = guardrail.validate(output)

        self.assertTrue(result["valid"])
        self.assertEqual(result["feedback"], "")

    def test_validate_with_exception_handling(self):
        """Test validation handles exceptions gracefully"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Create an object that raises exception when accessed
        class BadOutput:
            def __str__(self):
                raise Exception("Test exception")

        result = guardrail.validate(BadOutput())

        self.assertFalse(result["valid"])
        # The current implementation returns "No total_count found" when exception occurs in _extract_value
        self.assertIn("No total_count found", result["feedback"])

    def test_boundary_values(self):
        """Test validation at boundary values"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Exactly at minimum (should fail - needs to be greater than)
        output = {"total_count": 10}
        result = guardrail.validate(output)
        self.assertFalse(result["valid"])

        # Just above minimum
        output = {"total_count": 10.1}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

        # Just above minimum (integer)
        output = {"total_count": 11}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_complex_json_extraction(self):
        """Test extraction from complex JSON structures"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Complex nested JSON as string
        output = json.dumps({"response": {"data": {"metadata": {"total_count": 15}}}})

        # Currently only checks one level deep, so this should fail
        result = guardrail.validate(output)
        self.assertFalse(result["valid"])

        # One level deep should work
        output = json.dumps({"metadata": {"total_count": 15}})
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_validate_with_true_exception_in_validate_method(self):
        """Test validation method exception handling (lines 153-156)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock _extract_value to raise an exception
        with patch.object(
            guardrail, "_extract_value", side_effect=Exception("Test exception")
        ):
            result = guardrail.validate({"test": "data"})

            self.assertFalse(result["valid"])
            self.assertIn("An error occurred during validation", result["feedback"])
            self.assertIn("Test exception", result["feedback"])

    def test_unsupported_output_type_json_parsing(self):
        """Test unsupported output type with JSON parsing (lines 291-296)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Custom object that converts to valid JSON string
        class CustomObject:
            def __str__(self):
                return '{"total_count": 15}'

        result = guardrail.validate(CustomObject())
        self.assertTrue(result["valid"])

    def test_unsupported_output_type_text_extraction(self):
        """Test unsupported output type with text extraction (lines 295-296)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Custom object that converts to text with number
        class CustomObject:
            def __str__(self):
                return "Found total_count: 15 results"

        result = guardrail.validate(CustomObject())
        self.assertTrue(result["valid"])

    def test_unsupported_output_type_exception_in_str(self):
        """Test unsupported output type with exception in str conversion (lines 297-298)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Custom object that raises exception in str conversion
        class CustomObject:
            def __str__(self):
                raise Exception("String conversion error")

        result = guardrail.validate(CustomObject())
        self.assertFalse(result["valid"])
        self.assertIn("No total_count found", result["feedback"])
