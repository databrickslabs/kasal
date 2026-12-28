"""PromptOptimizationService: the judge lifecycle and which model judges a run."""

import pytest

from src.core.exceptions import BadRequestError
from src.schemas.prompt_optimization import PromptOptimizationRequest
from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization import service as svc_module
from src.services.prompt_optimization.service import (
    PromptOptimizationService,
    _resolve_judge_model,
)

from .support import EXAMPLES, all_patches, group, judge_service, local_mlflow, service


class TestJudgeLifecycle:
    @pytest.mark.asyncio
    async def test_create_from_crew_saves_library_and_scoped_copy(self, fake_mlflow):
        svc = judge_service()
        crew_id = "88ab4478-823c-4f12-b1ca-8e74c568995e"
        result = await svc.create_judge(
            "accuracy", "Rate accuracy 0-10.", crew_id=crew_id, group_context=group()
        )
        names = [name for name, _, _ in fake_mlflow.registered]
        assert names == ["accuracy", "crew_88ab4478823c__accuracy"]
        assert result["full_name"] == "crew_88ab4478823c__accuracy"
        # {{ outputs }} template variable auto-appended when missing
        assert "{{ outputs }}" in fake_mlflow.registered[0][1]
        # The model is the plain Kasal key — invoked through LLMManager, so no
        # provider URI wrapper is stored any more.
        assert result["model"] == svc_module.DEFAULT_TARGET_MODEL
        assert fake_mlflow.registered[0][2] == svc_module.DEFAULT_TARGET_MODEL

    @pytest.mark.asyncio
    async def test_create_without_crew_saves_library_only(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("style", "Judge style of {{ outputs }}.")
        assert [n for n, _, _ in fake_mlflow.registered] == ["style"]

    @pytest.mark.asyncio
    async def test_judges_go_to_the_resolved_registry(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("style", "Judge style of {{ outputs }}.")
        # Local mode: the launch tracking URI, no UC schema prefix.
        assert fake_mlflow.targets == [("http://127.0.0.1:5555", None)]

    @pytest.mark.asyncio
    async def test_create_validates_inputs(self, fake_mlflow):
        svc = judge_service()
        with pytest.raises(ValueError, match="name"):
            await svc.create_judge("   ", "criteria")
        with pytest.raises(ValueError, match="instructions"):
            await svc.create_judge("ok", "   ")

    @pytest.mark.asyncio
    async def test_create_requires_local_mode(self, fake_mlflow, monkeypatch):
        local_mlflow(monkeypatch, None)
        svc = judge_service()
        with pytest.raises(ValueError, match="local MLflow"):
            await svc.create_judge("x", "y")

    @pytest.mark.asyncio
    async def test_update_replaces_instructions_keeps_model(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("acc", "Old criteria for {{ outputs }}.")
        fake_mlflow.registered.clear()
        result = await svc.update_judge(
            "acc", instructions="New criteria.", group_context=group()
        )
        assert len(fake_mlflow.registered) == 1
        name, instructions, model = fake_mlflow.registered[0]
        assert name == "acc"
        assert "New criteria." in instructions
        assert "{{ outputs }}" in instructions
        assert model == svc_module.DEFAULT_TARGET_MODEL  # unchanged from creation
        assert result["model"] == svc_module.DEFAULT_TARGET_MODEL

    @pytest.mark.asyncio
    async def test_update_model_keeps_instructions(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("acc", "Keep these criteria for {{ outputs }}.")
        memory = {"schema_version": 1, "episodic_trace_ids": ["t1"]}
        fake_mlflow.specs["acc"].memory = memory
        fake_mlflow.specs["acc"].instructions += "\n"
        fake_mlflow.registered.clear()
        await svc.update_judge("acc", model="deepseek-v4-pro", group_context=group())
        name, instructions, model = fake_mlflow.registered[0]
        assert model == "deepseek-v4-pro"
        assert "Keep these criteria" in instructions
        assert fake_mlflow.specs["acc"].memory == memory
        await svc.update_judge("acc", instructions="New criteria for {{ outputs }}.")
        assert fake_mlflow.specs["acc"].memory is None

    @pytest.mark.asyncio
    async def test_update_with_nothing_to_change_rejected(self, fake_mlflow):
        svc = judge_service()
        with pytest.raises(ValueError, match="Nothing to update"):
            await svc.update_judge("acc")

    @pytest.mark.asyncio
    async def test_update_of_an_unknown_judge_is_a_clear_error(self, fake_mlflow):
        svc = judge_service()
        with pytest.raises(ValueError, match="not found"):
            await svc.update_judge("ghost", instructions="x")
        assert fake_mlflow.registered == []

    @pytest.mark.asyncio
    async def test_assign_copies_source_into_crew_scope(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("shared", "Shared criteria for {{ outputs }}.")
        fake_mlflow.registered.clear()
        result = await svc.assign_judge(
            "shared", "11112222-3333-4444-5555-666677778888"
        )
        assert result["full_name"] == "crew_111122223333__shared"
        name, instructions, model = fake_mlflow.registered[0]
        assert name == "crew_111122223333__shared"
        assert "Shared criteria" in instructions
        assert model == svc_module.DEFAULT_TARGET_MODEL

    @pytest.mark.asyncio
    async def test_assign_of_an_unknown_judge_is_a_clear_error(self, fake_mlflow):
        svc = judge_service()
        with pytest.raises(ValueError, match="not in the library"):
            await svc.assign_judge("ghost", "11112222-3333-4444-5555-666677778888")

    @pytest.mark.asyncio
    async def test_delete_removes_the_judge(self, fake_mlflow):
        svc = judge_service()
        assert await svc.delete_judge("obsolete") is True
        assert fake_mlflow.deleted == ["obsolete"]

    @pytest.mark.asyncio
    async def test_list_splits_library_and_crew_judges(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("lib", "Library judge for {{ outputs }}.")
        await svc.assign_judge("lib", "aaaabbbbccccdddd")
        judges = await svc.list_judges()
        by_full = {j["full_name"]: j for j in judges}
        assert by_full["lib"]["crew_id"] is None
        assert by_full["crew_aaaabbbbcccc__lib"]["crew_id"] == "aaaabbbbcccc"
        assert by_full["crew_aaaabbbbcccc__lib"]["name"] == "lib"
        assert by_full["lib"]["model"] == svc_module.DEFAULT_TARGET_MODEL

    @pytest.mark.asyncio
    async def test_list_links_each_judge_to_its_mlflow_page(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("lib", "Library judge for {{ outputs }}.")
        (row,) = await svc.list_judges()
        assert row["url"] == "http://127.0.0.1:5555/#/prompts/kasal_judge__lib"

    @pytest.mark.asyncio
    async def test_registry_info_says_where_judges_live(self, fake_mlflow):
        svc = judge_service()
        info = await svc.judge_registry_info()
        assert info == {
            "kind": "local",
            "location": "http://127.0.0.1:5555",
            "url": "http://127.0.0.1:5555/#/prompts",
            "message": None,
        }

    @pytest.mark.asyncio
    async def test_registry_info_explains_a_missing_backend(
        self, fake_mlflow, monkeypatch
    ):
        local_mlflow(monkeypatch, None)
        svc = judge_service()
        info = await svc.judge_registry_info()
        assert info["kind"] is None and "No MLflow backend" in info["message"]
        assert await svc.list_judges() == []

    @pytest.mark.asyncio
    async def test_every_operation_pins_the_experiment(self, fake_mlflow):
        svc = judge_service()
        await svc.create_judge("a", "b {{ outputs }}")
        await svc.list_judges()
        await svc.delete_judge("a")
        # create, list and delete each pinned (assign/update covered above via
        # the same helper); the exact count just needs to be one per call.
        assert len(fake_mlflow.experiments) == 3


class TestJudgeModelResolution:
    """Target == judge is self-preference: the judge prefers its own outputs, so
    the score climbs whether or not the prompts improved. Because that score is
    the fitness function GEPA optimises against, the run is REFUSED rather than
    warned about — a warning still produced an authoritative-looking number that
    nobody could distinguish from a real gain."""

    def test_explicit_request_value_wins(self):
        assert (
            _resolve_judge_model(
                "asked-for", "target", "x", configured="configured-judge"
            )
            == "asked-for"
        )

    def test_configured_default_used_when_unset(self):
        judge = "configured-judge"
        assert _resolve_judge_model(None, "target", "x", configured=judge) == judge
        assert _resolve_judge_model("   ", "target", "x", configured=judge) == judge

    def test_configured_default_equal_to_target_is_refused(self):
        """A configured judge that happens to BE the target buys nothing, and
        must not look like a deliberate, safe choice."""
        with pytest.raises(BadRequestError) as err:
            _resolve_judge_model(None, "target", "run x", configured="target")
        assert "Configuration → MLflow" in str(err.value)

    def test_no_judge_configured_is_refused(self):
        """Silently falling back to the target is what made every unconfigured
        run report a meaningless score."""
        with pytest.raises(BadRequestError) as err:
            _resolve_judge_model(None, "the-target", "run x", configured=None)
        assert "the-target" in str(err.value)
        assert "Optimize dialog" in str(err.value)

    def test_explicitly_choosing_the_target_is_refused(self):
        """The hand-picked case: the old guard only covered defaulting, so
        selecting the same model in both dropdowns sailed through."""
        with pytest.raises(BadRequestError):
            _resolve_judge_model("t", "t", "run x")

    @pytest.mark.asyncio
    async def test_start_optimization_records_a_non_target_judge(self):
        svc, patches = service()
        with all_patches(patches):
            result = await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent",
                    examples=EXAMPLES,
                    model="target-model",
                ),
                group(),
            )
            await run_state_mod._RUNS[result["run_id"]]["task"]
            kwargs = (
                PromptOptimizationService._execute_optimization_sync.call_args.kwargs
            )
        assert kwargs["target_model"] == "target-model"
        assert kwargs["judge_model"] == "independent-judge"
        run = await svc.get_run(result["run_id"], group())
        # Recorded on the run so a reader can tell whether it judged itself.
        assert run["judge_model"] == "independent-judge"
        assert run["model"] == "target-model"
