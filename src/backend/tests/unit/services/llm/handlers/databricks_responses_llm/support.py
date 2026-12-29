"""DatabricksResponsesLLM loaded on a fake OpenAICompletion base, for the handler suites."""

import importlib.util
import pathlib
import sys
from unittest.mock import MagicMock


class FakeLLMStreamChunkEvent:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


fake_event_bus = MagicMock()


class FakeOpenAICompletion:
    """Minimal stand-in for the transport's OpenAICompletion, the handler's base."""

    def __init__(self, **kwargs):
        self.model = kwargs.get("model", "test-model")
        self.api_key = kwargs.get("api_key")
        self.base_url = kwargs.get("base_url")
        self.timeout = kwargs.get("timeout", 120)
        self.max_tokens = kwargs.get("max_tokens")
        self.auto_chain = False
        self.auto_chain_reasoning = False
        self.parse_tool_outputs = False
        self.client = MagicMock()
        self._last_response_id = None
        self._last_reasoning_items = []

    # CrewAI 1.14+ moved the OpenAI client to a private attr via _get_sync_client()
    def _get_sync_client(self):
        return self.client

    # Methods that the subclass may call via super()
    def _prepare_responses_params(self, messages, tools=None, response_model=None):
        params = {
            "model": self.model,
            "input": list(messages) if messages else [],
        }
        if tools:
            params["tools"] = tools
        return params

    def _extract_function_calls_from_response(self, response):
        if not (hasattr(response, "output") and response.output):
            return []
        return [
            {
                "id": getattr(item, "id", ""),
                "name": getattr(item, "name", ""),
                "arguments": getattr(item, "arguments", "{}"),
            }
            for item in response.output
            if getattr(item, "type", None) == "function_call"
        ]

    def _extract_responses_token_usage(self, response):
        return {"prompt_tokens": 10, "completion_tokens": 20}

    def _track_token_usage_internal(self, usage):
        pass

    def _extract_reasoning_items(self, response):
        return []

    def _extract_builtin_tool_outputs(self, response):
        result = MagicMock()
        result.text = getattr(response, "output_text", "")
        return result

    def _apply_stop_words(self, text):
        return text

    def _validate_structured_output(self, content, response_model):
        return content

    def _handle_tool_execution(self, name, arguments, available_functions):
        # Mirrors the real base signature (core/llm/transport/base.py):
        # (name, arguments, available_functions) — no from_task/from_agent.
        if name in (available_functions or {}):
            return f"result_{name}"
        return None

    def _emit_call_completed_event(self, **kwargs):
        pass

    def _emit_call_failed_event(self, **kwargs):
        pass

    def supports_function_calling(self):
        return True

    def supports_stop_words(self):
        return True


HANDLER_MODULE_KEY = "src.services.llm.handlers.databricks_responses_llm"


def handler_path():
    """The handler's file, derived from its module key so it follows a move."""
    here = pathlib.Path(__file__).resolve()
    backend = next(p for p in here.parents if (p / "src" / "services").is_dir())
    path = backend.joinpath(*HANDLER_MODULE_KEY.split(".")).with_suffix(".py")
    assert path.exists(), f"handler moved? {path}"
    return str(path)


def load_handler_on_fake_base():
    """Load the handler file on its own, with _FakeOpenAICompletion as its base.

    The transport and the event bus are replaced in sys.modules while the file
    executes, so its class subclasses the fake above even when the real modules
    are already imported; loading by path also skips the package __init__ and
    its heavy imports. sys.modules is restored unconditionally afterwards: a
    MagicMock left standing in for ``src.core.events`` makes every later
    ``src.core.events.bus`` import fail with "not a package".
    """
    stubs = {
        "src.core.llm.transport": MagicMock(OpenAICompletion=FakeOpenAICompletion),
        "src.core.events": MagicMock(
            LLMCallType=MagicMock(LLM_CALL="LLM_CALL", TOOL_CALL="TOOL_CALL"),
            LLMStreamChunkEvent=FakeLLMStreamChunkEvent,
            event_bus=fake_event_bus,
        ),
    }
    keys = [*stubs, HANDLER_MODULE_KEY]
    saved = {key: sys.modules[key] for key in keys if key in sys.modules}
    path = handler_path()
    sys.modules.update(stubs)
    try:
        spec = importlib.util.spec_from_file_location(HANDLER_MODULE_KEY, path)
        module = importlib.util.module_from_spec(spec)
        sys.modules[HANDLER_MODULE_KEY] = module
        spec.loader.exec_module(module)
        return module
    finally:
        for key in keys:
            if key in saved:
                sys.modules[key] = saved[key]
            else:
                sys.modules.pop(key, None)


handler_module = load_handler_on_fake_base()


DatabricksResponsesLLM = handler_module.DatabricksResponsesLLM

#: The handler's request/response logging sibling, as the handler above imported
#: it (its relative import resolves to the real module): patch its ``logger``.
diagnostics_module = sys.modules[
    "src.services.llm.handlers.databricks_responses_diagnostics"
]
