"""The deploy step's prompts stay small however large the metric view specs are.

A deploy with a several-hundred-KB ``yaml_specs_json`` (the metric views of a real report)
once sent an LLM request of about 1.7 M tokens. The deployer's result carries the whole spec
map (``yaml``, read by the flow's injection), so the spec map must not be part of any request
the model receives. This drives the real tool loop of the LLM transport with a fake SDK client,
the real deployer in dry run, and only the warehouse validation stubbed.
"""

import json
from types import SimpleNamespace

from src.core.llm.transport.completion import OpenAICompletion
from src.services.tools import metric_view_deployer_tool as mvd

#: A request in this step is the conversation and the tool schema, never the specs.
MAX_REQUEST_CHARS = 20_000


def _view_yaml(index: int, measures: int = 60) -> str:
    lines = ["version: 1.1", f"source: main.shop.fact_{index}", "dimensions:"]
    for d in range(12):
        lines += [f"  - name: dim_{d}", f"    expr: src.dim_{d}"]
    lines.append("measures:")
    for m in range(measures):
        lines += [
            f"  - name: measure_{m}",
            f"    expr: SUM(src.amount_{m} * src.rate_{m} + src.tax_{m})",
            f'    comment: "PBI: Measure {m} · ' + "x" * 300 + '"',
        ]
    return "\n".join(lines) + "\n"


class _FakeCompletions:
    """Records each request's size; first asks for the deployer, then answers."""

    def __init__(self):
        self.sizes: list[int] = []

    def create(self, **params):
        self.sizes.append(len(json.dumps(params, default=str)))
        if len(self.sizes) == 1:
            call = SimpleNamespace(
                id="call_1",
                type="function",
                function=SimpleNamespace(name="Metric View Deployer", arguments="{}"),
            )
            message = SimpleNamespace(content=None, tool_calls=[call], role="assistant")
            finish = "tool_calls"
        else:
            message = SimpleNamespace(content="done", tool_calls=None, role="assistant")
            finish = "stop"
        choice = SimpleNamespace(message=message, finish_reason=finish, index=0)
        usage = SimpleNamespace(prompt_tokens=1, completion_tokens=1, total_tokens=2)
        return SimpleNamespace(
            id="x",
            model="m",
            choices=[choice],
            usage=usage,
            object="chat.completion",
            created=0,
        )


def test_no_request_carries_the_spec_map_of_a_large_deploy(monkeypatch):
    specs = {f"fact_{i}": _view_yaml(i) for i in range(24)}
    specs_json = json.dumps(specs)
    assert len(specs_json) > 500_000  # the case that broke: several hundred KB of specs

    monkeypatch.setattr(
        mvd.MetricViewDeployerTool,
        "_validate_views",
        lambda self, views, opts: {k: {"status": "validated"} for k in views},
    )
    tool = mvd.MetricViewDeployerTool(
        yaml_specs_json=specs_json,
        dry_run=True,
        catalog="main",
        schema_name="default",
        warehouse_id="wh",
        result_as_answer=True,
    )

    def run_deployer(**_kwargs):
        return tool._run()

    run_deployer.result_as_answer = (
        True  # what wrap_tool stamps from the tool's setting
    )

    fake = _FakeCompletions()
    llm = OpenAICompletion(model="gpt-4o", api_key="x")
    llm._client = SimpleNamespace(chat=SimpleNamespace(completions=fake))
    schema = {
        "type": "function",
        "function": {
            "name": "Metric View Deployer",
            "description": "Deploy metric views",
            "parameters": {"type": "object", "properties": {}},
        },
    }
    messages = [
        {"role": "system", "content": "You are a platform engineer."},
        {"role": "user", "content": "Deploy the metric views from the previous step."},
    ]

    llm.call(
        messages,
        tools=[schema],
        available_functions={"Metric View Deployer": run_deployer},
    )

    assert fake.sizes, "the transport made no request"
    assert max(fake.sizes) < MAX_REQUEST_CHARS, fake.sizes
