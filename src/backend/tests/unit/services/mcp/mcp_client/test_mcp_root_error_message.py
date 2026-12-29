"""MCP test-connection reports the real cause, not the anyio TaskGroup wrapper.

Marketplace test 2026-12-21: "unhandled errors in a TaskGroup (1 sub-exception)".
"""

from src.services.mcp.mcp_client.connection_check import root_error_message


class TestMcpTestConnectionMessage:
    def test_task_group_is_unwrapped_to_the_real_cause(self):
        error = ExceptionGroup(
            "unhandled errors in a TaskGroup",
            [ConnectionRefusedError("Connection refused")],
        )
        assert root_error_message(error) == "Connection refused"

    def test_nested_groups_are_unwrapped(self):
        error = ExceptionGroup("outer", [ExceptionGroup("inner", [TimeoutError()])])
        assert root_error_message(error) == "TimeoutError"

    def test_a_plain_error_passes_through(self):
        assert root_error_message(ValueError("bad url")) == "bad url"
