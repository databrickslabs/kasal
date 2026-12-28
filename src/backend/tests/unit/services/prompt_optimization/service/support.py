"""Fakes and builders shared by the PromptOptimizationService suites."""

import contextlib
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization import service as svc_module
from src.services.prompt_optimization.gepa import reflection as gepa_reflection
from src.services.prompt_optimization.service import PromptOptimizationService
from src.utils.user_context import GroupContext

EXAMPLES = [
    "get the news",
    "run crew",
    "create an agent for support",
    "analyze sales",
    "make a report",
]


# Every column `_row_to_public` reads, so a fake row is shaped like the model.
ROW_DEFAULTS = {
    "id": "r",
    "kind": "template",
    "target_name": "detect_intent",
    "crew_id": None,
    "status": "pending",
    "error": None,
    "model": None,
    "judge_model": None,
    "reflection_model": None,
    "budget": None,
    "dataset_size": 0,
    "executions_used": None,
    "execution_cap": None,
    "candidates_tried": None,
    "human_feedback_count": None,
    "initial_score": None,
    "final_score": None,
    "baseline_template": None,
    "optimized_template": None,
    "baseline_fields": None,
    "optimized_fields": None,
    "before_image": None,
    "applied": False,
    "applied_at": None,
    "applied_by": None,
    "group_id": None,
    "group_email": None,
    "created_by_email": None,
}


class FakeRunRepo:
    """In-memory PromptOptimizationRunRepository over SimpleNamespace rows."""

    def __init__(self):
        self.rows = {}

    async def create(self, data):
        now = datetime.utcnow()
        row = SimpleNamespace(
            **{
                **ROW_DEFAULTS,
                "created_at": now,
                "updated_at": now,
                **data,
            }
        )
        self.rows[row.id] = row
        return row

    async def get(self, run_id):
        return self.rows.get(run_id)

    async def get_by_group(self, run_id, group_id):
        row = self.rows.get(run_id)
        return row if row is not None and row.group_id == group_id else None

    async def list_by_group(self, group_id, limit=50):
        rows = [r for r in self.rows.values() if r.group_id == group_id]
        rows.sort(key=lambda r: r.created_at, reverse=True)
        return rows[:limit]

    async def update_fields(self, run_id, changes):
        row = self.rows.get(run_id)
        if row is None:
            return False
        for key, value in changes.items():
            setattr(row, key, value)
        row.updated_at = datetime.utcnow()
        return True

    async def delete(self, run_id, group_id):
        row = self.rows.get(run_id)
        if row is None or row.group_id != group_id:
            return False
        del self.rows[run_id]
        return True

    async def find_stale_active(self, group_id, stale_after_seconds):
        cutoff = datetime.utcnow() - timedelta(seconds=stale_after_seconds)
        return [
            r
            for r in self.rows.values()
            if r.status in ("pending", "running")
            and r.updated_at < cutoff
            and r.group_id == group_id
        ]


def group(gid="grp1"):
    return GroupContext(
        group_ids=[gid], group_email="user@example.com", email_domain="example.com"
    )


@contextlib.contextmanager
def all_patches(patches):
    """Enter every patch `service` produced (count varies per scenario)."""
    with contextlib.ExitStack() as stack:
        for patch_cm in patches:
            stack.enter_context(patch_cm)
        yield


def attach_run_repo(svc):
    """Give a service the fake repo AND route background persistence to it.

    `_persist_run_changes` opens its OWN session (background work must never
    reuse the request session), so it has to be redirected here or it would hit
    a real database.
    """
    repo = FakeRunRepo()
    svc.run_repository = repo

    async def fake_persist(run_id, changes):
        await repo.update_fields(run_id, changes)

    return repo, patch.object(run_state_mod, "_persist_run_changes", fake_persist)


def service(template="TEMPLATE", sync_result=None, sync_error=None):
    svc = PromptOptimizationService(MagicMock())
    svc.model_repository = MagicMock()
    svc.model_repository.find_by_key = AsyncMock(
        return_value=SimpleNamespace(provider="databricks")
    )
    svc._resolve_registry = AsyncMock(
        return_value=("http://127.0.0.1:5555", "kasal_detect_intent_grp1")
    )
    repo, persist_patch = attach_run_repo(svc)
    svc._test_run_repo = repo
    patches = [
        patch.object(
            svc_module.TemplateService,
            "get_effective_template_content",
            AsyncMock(return_value=template),
        ),
        persist_patch,
    ]
    if sync_error is not None:
        patches.append(
            patch.object(
                PromptOptimizationService,
                "_execute_optimization_sync",
                MagicMock(side_effect=sync_error),
            )
        )
    else:
        patches.append(
            patch.object(
                PromptOptimizationService,
                "_execute_optimization_sync",
                MagicMock(
                    return_value=sync_result
                    or {
                        "optimized_template": "BETTER TEMPLATE",
                        "initial_score": 0.5,
                        "final_score": 0.9,
                    }
                ),
            )
        )
    return svc, patches


def local_mlflow(monkeypatch, uri):
    """The workspace's local MLflow server (Configuration → MLflow), or None."""
    monkeypatch.setattr(
        "src.services.mlflow.service.MLflowService.configured_local_uri",
        AsyncMock(return_value=uri),
    )


class FakeJudgeStore:
    """In-memory stand-in for JudgeRegistry, plus the bare `mlflow` module
    mlflow_session needs. Records what the service saved and deleted and which
    experiments it pinned, so judge-lifecycle tests never touch a registry."""

    def __init__(self):
        import types

        from src.services.prompt_optimization.judge_registry import JudgeSpec

        self.registered = []  # (full_name, instructions, model)
        self.deleted = []
        self.experiments = []
        self.targets = []  # (registry_uri, uc_schema) per registry construction
        self.specs = {}
        store = self

        class Registry:
            def __init__(self, registry_uri, uc_schema=None, client=None):
                store.targets.append((registry_uri, uc_schema))
                self.uc_schema = uc_schema

            def prompt_name(self, full_name):
                base = f"kasal_judge__{full_name}"
                return f"{self.uc_schema}.{base}" if self.uc_schema else base

            def list(self, crew_prefix=None):
                return [
                    spec
                    for name, spec in store.specs.items()
                    if not crew_prefix or name.startswith(crew_prefix)
                ]

            def load(self, full_name):
                return store.specs.get(full_name)

            def save(
                self, full_name, instructions, model, commit_message=None, memory=None
            ):
                spec = JudgeSpec(
                    full_name,
                    instructions,
                    model,
                    version=len(store.registered) + 1,
                    memory=memory,
                )
                store.specs[full_name] = spec
                store.registered.append((full_name, instructions, model))
                return spec

            def delete(self, full_name):
                store.deleted.append(full_name)
                store.specs.pop(full_name, None)
                return True

        self.registry_cls = Registry
        mlflow = types.ModuleType("mlflow")
        mlflow.get_tracking_uri = lambda: "prev://"
        mlflow.set_tracking_uri = lambda uri: None
        mlflow.set_experiment = lambda name: store.experiments.append(name)
        self.modules = {"mlflow": mlflow}


def judge_service():
    return PromptOptimizationService(MagicMock())


LAZY_IMPORTS = (
    "openai",
    "openai.resources",
    "openai.resources.chat",
    "openai.resources.chat.completions",
    "openai.resources.completions",
    "openai.resources.embeddings",
    "openai.resources.images",
    "openai.resources.beta",
    "openai.resources.beta.chat",
    "openai.resources.beta.chat.completions",
    "openai.resources.responses",
    "litellm",
    "mlflow.openai",
)


# The keyword arguments the body passes mlflow.genai.optimize_prompts. A fake
# handed any other set fails, as the real keyword-only signature would.
OPTIMIZE_PROMPTS_ARGS = frozenset(
    {
        "predict_fn",
        "train_data",
        "prompt_uris",
        "optimizer",
        "scorers",
        "aggregation",
        "enable_tracking",
    }
)


def optimize_call(kwargs):
    """One optimize_prompts call's arguments, checked against the real set."""
    assert set(kwargs) == OPTIMIZE_PROMPTS_ARGS
    return SimpleNamespace(**kwargs)


class FakeFeedback:
    def __init__(self, name=None, value=None, rationale=None):
        self.name = name
        self.value = value
        self.rationale = rationale


class FakePromptClient:
    """Stands in for MlflowClient's prompt-registry surface. `template` is what
    load_prompt hands back — the fake optimizer moves it to simulate GEPA
    writing a new candidate to the registry."""

    def __init__(self, template=""):
        self.template = template
        self.registered = []

    def register_prompt(self, name, template, commit_message=None):
        self.registered.append((name, template))
        self.template = template
        return SimpleNamespace(uri=f"prompts:/{name}/1")

    def load_prompt(self, uri):
        return SimpleNamespace(template=self.template, uri=uri)


class FakeOptimizeStack:
    """The mlflow + gepa module tree both sync bodies import."""

    def __init__(self, optimize_prompts):
        import types

        self.client = FakePromptClient()
        self.registry_uris = []
        self.tracking_uris = []
        self.gepa_optimize_calls = []

        registry = self

        mlflow = types.ModuleType("mlflow")
        mlflow.set_registry_uri = lambda uri: registry.registry_uris.append(uri)
        mlflow.get_registry_uri = lambda: (
            registry.registry_uris[-1] if registry.registry_uris else ""
        )
        mlflow.get_tracking_uri = lambda: "prev://"
        mlflow.set_tracking_uri = lambda uri: registry.tracking_uris.append(uri)
        mlflow.set_experiment = lambda name: None
        mlflow.MlflowClient = lambda **kwargs: registry.client
        mlflow.search_traces = lambda **kwargs: []
        mlflow.update_current_trace = lambda **kwargs: None

        entities = types.ModuleType("mlflow.entities")
        entities.Feedback = FakeFeedback

        genai = types.ModuleType("mlflow.genai")
        genai.optimize_prompts = optimize_prompts

        optimize = types.ModuleType("mlflow.genai.optimize")

        class GepaPromptOptimizer:
            def __init__(self, reflection_model, max_metric_calls, gepa_kwargs=None):
                self.reflection_model = reflection_model
                self.max_metric_calls = max_metric_calls
                self.gepa_kwargs = gepa_kwargs or {}

        optimize.GepaPromptOptimizer = GepaPromptOptimizer

        scorers = types.ModuleType("mlflow.genai.scorers")
        scorers.scorer = lambda fn: fn  # identity: the body's plain functions
        scorers.list_scorers = lambda: []

        trace_mod = types.ModuleType("mlflow.models.evaluation.utils.trace")
        trace_mod.FLAVOR_TO_MODULE_NAME = {"openai": "openai", "crewai": "crewai"}

        autolog_mod = types.ModuleType("mlflow.utils.autologging_utils")
        # Pre-seeded with a value that must be RESTORED, not left disabled.
        autolog_mod.AUTOLOGGING_INTEGRATIONS = {"openai": {"disable": False}}
        self.autolog = autolog_mod.AUTOLOGGING_INTEGRATIONS

        gepa = types.ModuleType("gepa")

        def gepa_optimize(**kwargs):
            registry.gepa_optimize_calls.append(kwargs)
            return None

        gepa.optimize = gepa_optimize

        self.modules = {
            "mlflow": mlflow,
            "mlflow.entities": entities,
            "mlflow.genai": genai,
            "mlflow.genai.optimize": optimize,
            "mlflow.genai.scorers": scorers,
            "mlflow.models": types.ModuleType("mlflow.models"),
            "mlflow.models.evaluation": types.ModuleType("mlflow.models.evaluation"),
            "mlflow.models.evaluation.utils": types.ModuleType(
                "mlflow.models.evaluation.utils"
            ),
            "mlflow.models.evaluation.utils.trace": trace_mod,
            "mlflow.utils": types.ModuleType("mlflow.utils"),
            "mlflow.utils.autologging_utils": autolog_mod,
            "gepa": gepa,
        }
        for name in LAZY_IMPORTS:
            self.modules.setdefault(name, types.ModuleType(name))


@contextlib.contextmanager
def fake_stack(optimize_prompts, completion):
    """Install the fake mlflow/gepa tree and the fake LLM for one body call."""
    import sys

    stack = FakeOptimizeStack(optimize_prompts)
    with (
        patch.dict(sys.modules, stack.modules),
        patch.object(gepa_reflection, "_sync_llm_completion", completion),
    ):
        # The bridge patches gepa.optimize in place; it must re-install against
        # the fake module rather than reuse a wrapper from a previous test.
        yield stack


def recording_completion(handler, calls):
    def completion(loop, messages, model, max_tokens, **kwargs):
        calls.append(
            {
                "model": model,
                "messages": messages,
                "max_tokens": max_tokens,
                "text": " ".join(str(m.get("content", "")) for m in messages),
                **kwargs,
            }
        )
        return handler(calls[-1])

    return completion


def forward_to(repo_update):
    """A group-checked service updater that delegates to a repository mock.

    Awaits the mock so ``assert_awaited_once_with`` in the tests still describes
    the write that happened.
    """

    async def _update(_self, entity_id, fields, group_context=None):
        # `_self`: patch.object replaces an unbound method, so the instance is
        # passed positionally.
        return bool(await repo_update(entity_id, fields))

    return _update


def crew_fixture():
    """A one-agent/one-task crew, serialized exactly as the service does."""
    agent = SimpleNamespace(
        id="a1",
        name="Researcher",
        role="Researcher",
        goal="Find facts",
        backstory="Experienced",
        tools=[],
        llm="m",
        # Real Agent rows always have this; the apply path is group-checked.
        group_id=None,
    )
    task = SimpleNamespace(
        id="t1",
        name="Research",
        description="Do the research",
        expected_output="A table",
        tools=[],
        agent_id="a1",
        group_id=None,
    )
    doc, keys = svc_module._serialize_crew_doc([agent], [task])
    agents_yaml = {
        "Researcher": {
            "name": "Researcher",
            "role": agent.role,
            "goal": agent.goal,
            "backstory": agent.backstory,
            "tools": [],
            "llm": "m",
            "_field_prefix": "agent.a1",
        }
    }
    tasks_yaml = {
        "Research": {
            "name": "Research",
            "description": task.description,
            "expected_output": task.expected_output,
            "tools": [],
            "agent": "Researcher",
            "async_execution": False,
            "context": [],
            "_field_prefix": "task.t1",
        }
    }
    return doc, keys, agents_yaml, tasks_yaml


def variant(doc, marker):
    """A structurally VALID mutation of the crew doc (parses, same key set)."""
    return doc.replace("GOAL: Find facts", f"GOAL: Find facts about {marker}")


class CrewOptimizationHarness:
    """Drives _execute_crew_optimization_sync against fake mlflow/gepa, walking given docs as GEPA candidates."""

    RUN_ID = "run123"

    def _drive(
        self,
        docs,
        judge_replies=None,
        max_metric_calls=10,
        on_candidate=None,
        samples_env=None,
    ):
        """Run the body while a fake optimizer walks `docs` as GEPA candidates."""
        baseline_doc, keys, agents_yaml, tasks_yaml = crew_fixture()
        calls = []
        replies = list(judge_replies or [])
        executions = {"n": 0, "payloads": []}
        scored = []

        run_state_mod._RUNS[self.RUN_ID] = {
            "run_id": self.RUN_ID,
            "status": "running",
            "group_id": "grp1",
            "executions_used": 0,
            "candidates_tried": 0,
        }

        def handler(call):
            if "reply with OK" in call["text"]:
                return "OK"
            if "GROUND TRUTH" in call["text"]:
                return "REFERENCE ANSWER: expect a table.\nMUST INCLUDE: sources"
            return replies.pop(0) if replies else "7"

        def fake_run_crew(loop, agents_yaml, tasks_yaml, model, timeout, **kwargs):
            executions["n"] += 1
            executions["payloads"].append((agents_yaml, tasks_yaml))
            return (
                f"Deliverable number {executions['n']} — a long enough answer "
                f"to clear the fifty character format floor."
            )

        def optimize_prompts(**kwargs):
            args = optimize_call(kwargs)
            fmt, correct = args.scorers
            for index, doc in enumerate(docs):
                if on_candidate:
                    on_candidate(index)
                stack.client.template = doc
                output = args.predict_fn(**args.train_data[0]["inputs"])
                scores = {
                    "output_format": fmt(outputs=output),
                    "output_correct": correct(
                        inputs=args.train_data[0]["inputs"], outputs=output
                    ),
                }
                scored.append((output, scores, args.aggregation(scores)))
            return SimpleNamespace(
                optimized_prompts=[
                    SimpleNamespace(template=docs[-1], uri="prompts:/c/2")
                ],
                initial_eval_score=0.4,
                final_eval_score=0.7,
            )

        with (
            fake_stack(optimize_prompts, recording_completion(handler, calls)) as stack,
            patch(
                "src.services.prompt_optimization.gepa.candidate_run._sync_run_crew",
                fake_run_crew,
            ),
        ):
            result = PromptOptimizationService._execute_crew_optimization_sync(
                loop=MagicMock(),
                baseline_doc=baseline_doc,
                field_keys=keys,
                objective="Crew 'Research': survey the market",
                rubric="- Research: A table",
                agents_yaml=agents_yaml,
                tasks_yaml=tasks_yaml,
                target_model="crew-model",
                judge_model="independent-judge",
                reflection_model="reflect-model",
                max_metric_calls=max_metric_calls,
                execution_timeout=60,
                registry_uri="databricks-uc",
                prompt_name="main.kasal.kasal_crew_x_grp1",
                crew_id="crew-uuid",
                cancel_run_id=self.RUN_ID,
                group_context=None,
                judge_samples=(int(samples_env) if samples_env is not None else None),
            )
        return SimpleNamespace(
            result=result,
            calls=calls,
            executions=executions,
            scored=scored,
            baseline_doc=baseline_doc,
            stack=stack,
        )

    def _drive_with_handler(self, handler, docs, judge_samples=None):
        baseline_doc, keys, agents_yaml, tasks_yaml = crew_fixture()
        calls = []
        run_state_mod._RUNS[self.RUN_ID] = {
            "run_id": self.RUN_ID,
            "status": "running",
            "group_id": "grp1",
            "executions_used": 0,
        }

        def optimize_prompts(**kwargs):
            args = optimize_call(kwargs)
            _, correct = args.scorers
            output = args.predict_fn(**args.train_data[0]["inputs"])
            correct(inputs=args.train_data[0]["inputs"], outputs=output)
            return SimpleNamespace(
                optimized_prompts=[SimpleNamespace(template=docs[0], uri="u")],
                initial_eval_score=0.1,
                final_eval_score=0.2,
            )

        with (
            fake_stack(optimize_prompts, recording_completion(handler, calls)),
            patch(
                "src.services.prompt_optimization.gepa.candidate_run._sync_run_crew",
                lambda *a, **k: "A deliverable long enough to clear the format floor easily.",
            ),
        ):
            return PromptOptimizationService._execute_crew_optimization_sync(
                loop=MagicMock(),
                baseline_doc=baseline_doc,
                field_keys=keys,
                objective="obj",
                rubric="- r",
                agents_yaml=agents_yaml,
                tasks_yaml=tasks_yaml,
                target_model="crew-model",
                judge_model="independent-judge",
                reflection_model="reflect-model",
                max_metric_calls=10,
                execution_timeout=60,
                registry_uri="databricks-uc",
                prompt_name="p",
                crew_id="crew-uuid",
                cancel_run_id=self.RUN_ID,
                group_context=None,
                judge_samples=judge_samples,
            )
