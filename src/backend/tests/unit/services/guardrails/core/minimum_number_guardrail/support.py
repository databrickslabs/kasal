"""The shared base case for the MinimumNumberGuardrail tests."""

import unittest


class MinimumNumberGuardrailCase(unittest.TestCase):
    """The default guardrail config every MinimumNumberGuardrail test starts from."""

    def setUp(self):
        """Set up test environment"""
        self.default_config = {
            "min_value": 10,
            "field_name": "total_count",
            "message": "The output should contain a 'total_count' value greater than 10",
        }
