"""Conversation builders and a transport probe shared by the retry LLM tests."""

from unittest.mock import Mock, patch

from src.services.llm.handlers.databricks_retry_llm import DatabricksRetryLLM


def conversation_with_a_tool_round():
    """CrewAI's shape after one tool round: hints on the system and the task
    prompt, and a tail that is NOT the task prompt (so the transport's rolling
    tail marker cannot stand in for the task-prompt breakpoint)."""
    return [
        {
            "role": "system",
            "content": "You are a researcher.",
            "cache_breakpoint": True,
        },
        {"role": "user", "content": "The task prompt.", "cache_breakpoint": True},
        {
            "role": "assistant",
            "content": "Looking it up.",
            "tool_calls": [
                {
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "search", "arguments": "{}"},
                }
            ],
        },
        {"role": "tool", "tool_call_id": "call_1", "content": "result"},
    ]


def sent_messages(model):
    """Run DatabricksRetryLLM.call() down to the wire; return the messages sent."""
    from types import SimpleNamespace
    from unittest.mock import PropertyMock

    from src.core.llm.transport import OpenAICompletion

    llm = DatabricksRetryLLM(model=model)
    response = SimpleNamespace(
        choices=[
            SimpleNamespace(
                message=SimpleNamespace(content="done", tool_calls=None),
                finish_reason="stop",
            )
        ],
        usage=None,
    )
    create = Mock(return_value=response)
    client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )
    with patch.object(
        OpenAICompletion, "client", new_callable=PropertyMock, return_value=client
    ):
        assert llm.call(conversation_with_a_tool_round()) == "done"
    return create.call_args.kwargs["messages"]
