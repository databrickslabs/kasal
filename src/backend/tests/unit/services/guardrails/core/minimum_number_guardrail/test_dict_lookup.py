"""MinimumNumberGuardrail finding the count field inside dict outputs."""

from src.services.guardrails.core.minimum_number_guardrail import MinimumNumberGuardrail

from .support import MinimumNumberGuardrailCase


class TestMinimumNumberGuardrailDictLookup(MinimumNumberGuardrailCase):
    """Finding the count field inside dict outputs."""

    def test_get_value_from_dict_special_cases(self):
        """Test special cases in dictionary value extraction"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Test MultiURLToolOutput structure
        output = {"total_count": 15, "results": ["url1", "url2"]}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

        # Test nested structure
        output = {"data": {"total_count": 15}}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_get_value_from_dict_multi_url_tool_output(self):
        """Test MultiURLToolOutput structure handling (lines 314-316)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Test MultiURLToolOutput structure with total_count
        output = {"total_count": 15, "results": ["url1", "url2", "url3"]}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_get_value_from_dict_metadata_related_fields(self):
        """Test metadata related fields searching (lines 335-340)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Test with count-related field in metadata
        output = {"metadata": {"items_count": 15, "size": 20}}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_get_value_from_dict_total_count_to_count_fallback(self):
        """Test total_count to count fallback (lines 349-351)"""
        config = {"min_value": 10, "field_name": "count"}
        guardrail = MinimumNumberGuardrail(config)

        # Test with total_count as alternative to count
        output = {"total_count": 15}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_get_value_from_dict_nested_related_fields(self):
        """Test nested dict related fields searching (lines 365-367)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Test with count-related field in nested structure
        output = {"data": {"results_count": 15}}
        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_get_value_from_dict_exact_multil_url_coverage(self):
        """Test to cover lines 314-316 MultiURLToolOutput exact match"""
        config = {"min_value": 10, "field_name": "total_count"}
        guardrail = MinimumNumberGuardrail(config)

        # This structure should hit the exact MultiURLToolOutput check
        output = {"total_count": 15, "results": ["url1", "url2"]}

        result = guardrail.validate(output)
        self.assertTrue(result["valid"])

    def test_multiurl_tool_output_exact_structure_coverage(self):
        """Test to cover lines 314-316 exact MultiURLToolOutput structure check"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # This exact structure should trigger the MultiURLToolOutput check on lines 314-316
        output = {"total_count": 15}  # Only total_count, no other fields

        result = guardrail.validate(output)
        self.assertTrue(result["valid"])
