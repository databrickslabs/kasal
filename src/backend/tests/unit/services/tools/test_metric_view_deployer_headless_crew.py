"""The deploy crew of the headless SDK keeps every LLM request small.

The earlier size test stamped ``result_as_answer`` on the deployer by hand, so it
never exercised the path the headless run takes: the crew definition names the
tool and no flag, the tool is wrapped by the runtime (``wrap_tool`` copies the
flag from the tool instance), and the deployer's result, which carries the whole
spec map (``yaml``), went back into the model's conversation as an observation.
This test follows that path: the real definition, the runtime's wrapper, the real
LLM transport loop, and a fake SDK client that records each request's size.
"""

import json
from pathlib import Path
from types import SimpleNamespace

from src.core.llm.transport.completion import OpenAICompletion
from src.services.execution.runtime.executor import wrap_tool
from src.services.tools import metric_view_deployer_tool as mvd

REPO = Path(__file__).resolve().parents[6]
DEPLOY_CREW = REPO / "src" / "docs" / "examples" / "crew_metric_view_deployer.json"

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


class _RecordingCompletions:
    """Asks for the deployer on the first request; answers with text after that."""

    def __init__(self) -> None:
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
        return SimpleNamespace(
            id="x",
            model="m",
            choices=[choice],
            usage=SimpleNamespace(prompt_tokens=1, completion_tokens=1, total_tokens=2),
            object="chat.completion",
            created=0,
        )


def _headless_definition_names_no_result_flag() -> None:
    definition = json.loads(DEPLOY_CREW.read_text(encoding="utf-8"))
    assert "result_as_answer" not in json.dumps(
        definition
    ), "premise: the headless deploy definition sets no result_as_answer"
    deployer = next(node for node in definition["nodes"] if node["type"] == "agentNode")
    assert deployer["data"]["tools"] == ["88"]


def test_the_deploy_crew_as_defined_keeps_every_request_under_the_bound(monkeypatch):
    _headless_definition_names_no_result_flag()
    specs_json = json.dumps({f"fact_{i}": _view_yaml(i) for i in range(24)})
    assert len(specs_json) > 500_000

    monkeypatch.setattr(
        mvd.MetricViewDeployerTool,
        "_validate_views",
        lambda self, views, opts: {k: {"status": "validated"} for k in views},
    )
    # The factory passes the definition's setting, which is absent: False.
    tool = mvd.MetricViewDeployerTool(
        yaml_specs_json=specs_json,
        dry_run=True,
        catalog="main",
        schema_name="default",
        warehouse_id="wh",
        result_as_answer=False,
    )
    wrapped = wrap_tool(tool)

    fake = _RecordingCompletions()
    llm = OpenAICompletion(model="gpt-4o", api_key="x")
    llm._client = SimpleNamespace(chat=SimpleNamespace(completions=fake))
    schema = {
        "type": "function",
        "function": {
            "name": tool.name,
            "description": tool.description,
            "parameters": {"type": "object", "properties": {}},
        },
    }
    messages = [
        {"role": "system", "content": "You are a Databricks platform engineer."},
        {"role": "user", "content": "Deploy the metric views from the previous step."},
    ]
    answer = llm.call(
        messages, tools=[schema], available_functions={tool.name: wrapped}
    )

    assert fake.sizes, "the transport made no request"
    assert max(fake.sizes) < MAX_REQUEST_CHARS, fake.sizes
    # The deployer's result is the step's answer: the model is not asked again,
    # and the flow's injection reads the spec map () from that answer.
    assert len(fake.sizes) == 1, fake.sizes
    assert json.loads(answer)["yaml"], "the answer must carry the spec map"
