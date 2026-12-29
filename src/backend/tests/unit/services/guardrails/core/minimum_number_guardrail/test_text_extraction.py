"""MinimumNumberGuardrail extracting the count from free text."""

from unittest.mock import MagicMock, patch

from src.services.guardrails.core.minimum_number_guardrail import MinimumNumberGuardrail

from .support import MinimumNumberGuardrailCase


class TestMinimumNumberGuardrailTextExtraction(MinimumNumberGuardrailCase):
    """Extracting the count from free text."""

    def test_extract_value_from_text_patterns(self):
        """Test various text patterns for number extraction"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        test_cases = [
            ("Found 15 items", True),
            ("total count: 15", True),
            ("15 results found", True),
            ("result count: 15", True),
            ("contains 15 entries", True),
            ("size is 15", True),
            ("Found 5 items", False),
            ("No numbers here", False),
        ]

        for text, should_pass in test_cases:
            result = guardrail.validate(text)
            self.assertEqual(
                result["valid"],
                should_pass,
                f"Text '{text}' should {'pass' if should_pass else 'fail'}",
            )

    def test_extract_value_from_text_empty_text(self):
        """Test text extraction with empty text (lines 378-379)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        result = guardrail.validate("")
        self.assertFalse(result["valid"])
        self.assertIn("No total_count found", result["feedback"])

    def test_extract_value_from_text_field_match_error(self):
        """Test text extraction field match conversion error (lines 392-393)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # This is harder to test directly, but we can test the fallback behavior
        result = guardrail.validate("total_count: invalid_number")
        self.assertFalse(result["valid"])

    def test_extract_value_from_text_json_match_error(self):
        """Test text extraction JSON match conversion error (lines 399-404)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock re.search to return a match with invalid group
        with patch("re.search") as mock_search:
            mock_match = MagicMock()
            mock_match.group.side_effect = ['"total_count": invalid', "invalid"]
            mock_search.return_value = mock_match

            result = guardrail.validate("some text")
            # Should fall back to other patterns
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_count_match_error(self):
        """Test text extraction count match conversion error (lines 426-427)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # This tests the error handling in count pattern matching
        with patch("re.search") as mock_search:
            # First call returns None (no field match)
            # Second call returns None (no JSON match)
            # Third call returns a match with invalid group
            mock_match = MagicMock()
            mock_match.group.side_effect = ["invalid_number"]
            mock_search.side_effect = [None, None, mock_match]

            result = guardrail.validate("found invalid_number items")
            # Should continue to try other patterns
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_proximity_match_error(self):
        """Test text extraction proximity match conversion error (lines 433-438)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock the proximity pattern to return invalid number
        with patch("re.search") as mock_search:
            mock_match = MagicMock()
            mock_match.group.side_effect = ["", "invalid"]  # group(0) then group(1)
            # Return None for first patterns, then mock_match for proximity
            mock_search.side_effect = [None, None, None, mock_match]

            result = guardrail.validate("total_count invalid")
            # Should continue to fallback patterns
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_number_processing_error(self):
        """Test text extraction number processing error (lines 457-461)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock re.findall to return invalid numbers
        with patch("re.findall", return_value=["invalid"]):
            result = guardrail.validate("some text with invalid numbers")
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_no_significant_numbers(self):
        """Test text extraction with no significant numbers (lines 456-460)"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Text with only small numbers (≤ 1)
        result = guardrail.validate("Found 0.5 and 1 items")
        self.assertFalse(result["valid"])

    def test_extract_value_from_text_no_numbers_at_all(self):
        """Test text extraction with no numbers found"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        result = guardrail.validate("This text has no numbers at all")
        self.assertFalse(result["valid"])
        self.assertIn("No total_count found", result["feedback"])

    def test_extract_value_from_text_json_conversion_error_coverage(self):
        """Test to cover lines 400-404 JSON match conversion error"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Use patch to make the JSON pattern match return invalid data
        with patch("re.search") as mock_search:
            # First call (field pattern) returns None
            # Second call (JSON pattern) returns a match that causes conversion error
            mock_match = MagicMock()
            mock_match.group.side_effect = ['"total_count": 15', "invalid_number"]

            def search_side_effect(pattern, text, flags=0):
                if "json_pattern" in str(pattern) or ":" in pattern:
                    return mock_match
                return None

            mock_search.side_effect = search_side_effect

            result = guardrail.validate("some text with JSON pattern")
            # Should fall back to other methods
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_proximity_conversion_error_coverage(self):
        """Test to cover lines 433-438 proximity match conversion error"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Mock to make proximity pattern fail conversion
        with patch("re.search") as mock_search:
            mock_match = MagicMock()
            mock_match.group.side_effect = ["total_count something", "not_a_number"]

            def search_side_effect(pattern, text, flags=0):
                if "proximity_pattern" in str(pattern) or "total_count" in pattern:
                    return mock_match
                return None

            mock_search.side_effect = search_side_effect

            result = guardrail.validate("total_count something not_a_number")
            # Should continue to fallback patterns
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_json_pattern_value_error_coverage(self):
        """Test to cover lines 400-404 ValueError in JSON pattern conversion"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        # Create text that will match JSON pattern but cause ValueError
        text = '"total_count": "not_a_valid_number"'

        # Mock re.search to simulate JSON pattern match with invalid number
        with patch("re.search") as mock_search:
            # Create mock for successful JSON pattern match
            json_mock = MagicMock()
            json_mock.group.side_effect = ['"total_count": "invalid"', "invalid"]

            def search_side_effect(pattern, text, flags=0):
                # First call (field pattern) returns None
                if "field_pattern" in str(pattern):
                    return None
                # Second call (JSON pattern) returns the mock
                elif ":" in pattern:
                    return json_mock
                return None

            mock_search.side_effect = search_side_effect

            result = guardrail.validate(text)
            # Should fail and continue to other patterns
            self.assertFalse(result["valid"])

    def test_extract_value_from_text_proximity_pattern_value_error_coverage(self):
        """Test to cover lines 433-438 ValueError in proximity pattern conversion"""
        guardrail = MinimumNumberGuardrail(self.default_config)

        text = "total_count has invalid_value"

        # Mock re.search to simulate proximity pattern match with invalid number
        with patch("re.search") as mock_search:
            proximity_mock = MagicMock()
            proximity_mock.group.side_effect = [
                "total_count invalid_value",
                "invalid_value",
            ]

            def search_side_effect(pattern, text, flags=0):
                # Return None for earlier patterns
                if (
                    "field_pattern" in str(pattern)
                    or ":" in pattern
                    or "count" in pattern
                ):
                    return None
                # Return mock for proximity pattern
                else:
                    return proximity_mock

            mock_search.side_effect = search_side_effect

            result = guardrail.validate(text)
            # Should fail and continue to number fallback
            self.assertFalse(result["valid"])
