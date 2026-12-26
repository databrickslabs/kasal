"""A run's inputs resolve ``{placeholder}`` values in a tool's config."""

from src.services.tools.tool_factory_utils.execution_inputs import (
    apply_execution_inputs,
    execution_inputs_from,
    resolve_placeholders,
)


class TestExecutionInputsFrom:
    def test_nested_inputs_win(self):
        config = {"inputs": {"inputs": {"report": "r1"}, "model": "m"}}
        assert execution_inputs_from(config, "T") == {"report": "r1"}

    def test_direct_inputs_drop_the_run_settings(self):
        config = {"inputs": {"report": "r1", "model": "m", "planning": True}}
        assert execution_inputs_from(config, "T") == {"report": "r1"}

    def test_only_run_settings_is_no_inputs(self):
        assert execution_inputs_from({"inputs": {"model": "m"}}, "T") is None

    def test_no_inputs(self):
        assert execution_inputs_from({}, "T") is None
        assert execution_inputs_from(None, "T") is None
        assert execution_inputs_from({"inputs": "text"}, "T") is None

    def test_nested_inputs_that_are_not_a_mapping_are_none(self):
        # Before, ``None.keys()`` raised and the tool was not built at all.
        assert execution_inputs_from({"inputs": {"inputs": None}}, "T") is None


class TestResolvePlaceholders:
    def test_replaces_known_placeholders_and_counts_them(self):
        tool_config = {"a": "{x}-{y}", "b": "{z}", "c": 5, "d": "plain"}
        count = resolve_placeholders(tool_config, {"x": 1, "y": "two"})
        assert count == 2
        assert tool_config == {"a": "1-two", "b": "{z}", "c": 5, "d": "plain"}

    def test_a_brace_that_is_no_placeholder_is_left(self):
        tool_config = {"a": "{not a name}"}
        assert resolve_placeholders(tool_config, {"x": 1}) == 0
        assert tool_config == {"a": "{not a name}"}


class TestApplyExecutionInputs:
    def test_resolves_and_drops_the_execution_inputs_key(self):
        tool_config = {"report_id": "{report}", "execution_inputs": {"stale": 1}}
        apply_execution_inputs({"inputs": {"report": "r1"}}, "T", tool_config)
        assert tool_config == {"report_id": "r1"}

    def test_without_inputs_the_config_is_untouched(self):
        tool_config = {"report_id": "{report}", "execution_inputs": {"kept": 1}}
        apply_execution_inputs({}, "T", tool_config)
        assert tool_config == {"report_id": "{report}", "execution_inputs": {"kept": 1}}
