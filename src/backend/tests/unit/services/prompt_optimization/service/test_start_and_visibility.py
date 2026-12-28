"""PromptOptimizationService: starting a run, mining examples, the registry it uses, and group-scoped visibility and apply."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.prompt_optimization import PromptOptimizationRequest
from src.services.prompt_optimization import run_state as run_state_mod
from src.services.prompt_optimization import runs as runs_mod
from src.services.prompt_optimization.service import PromptOptimizationService

from .support import (
    EXAMPLES,
    all_patches,
    attach_run_repo,
    group,
    local_mlflow,
    service,
)


class TestStartOptimization:
    @pytest.mark.asyncio
    async def test_inline_examples_run_completes(self):
        svc, patches = service()
        with all_patches(patches):
            result = await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=EXAMPLES
                ),
                group(),
            )
            run_id = result["run_id"]
            assert result["status"] == "pending"
            assert result["dataset_size"] == len(EXAMPLES)
            await run_state_mod._RUNS[run_id]["task"]
        run = await svc.get_run(run_id, group())
        assert run["status"] == "completed"
        assert run["optimized_template"] == "BETTER TEMPLATE"
        assert run["initial_score"] == 0.5
        assert run["final_score"] == 0.9
        assert run["baseline_template"] == "TEMPLATE"

    @pytest.mark.asyncio
    async def test_failure_is_captured_on_the_run(self):
        svc, patches = service(sync_error=RuntimeError("gepa exploded"))
        with all_patches(patches):
            result = await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=EXAMPLES
                ),
                group(),
            )
            await run_state_mod._RUNS[result["run_id"]]["task"]
        run = await svc.get_run(result["run_id"], group())
        assert run["status"] == "failed"
        assert "gepa exploded" in run["error"]

    @pytest.mark.asyncio
    async def test_too_few_examples_rejected(self):
        svc, patches = service()
        with (
            all_patches(patches),
            pytest.raises(ValueError, match="at least"),
        ):
            await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=["one", "two"]
                ),
                group(),
            )

    @pytest.mark.asyncio
    async def test_empty_template_rejected(self):
        svc, patches = service(template="   ")
        with (
            all_patches(patches),
            pytest.raises(ValueError, match="template"),
        ):
            await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=EXAMPLES
                ),
                group(),
            )


class TestMineExamples:
    @pytest.mark.asyncio
    async def test_filters_dedupes_and_respects_cutoff(self):
        svc = PromptOptimizationService(MagicMock())
        now = datetime.utcnow()
        rows = [
            SimpleNamespace(prompt="get the news", status="success", created_at=now),
            SimpleNamespace(
                prompt="Get The News", status="success", created_at=now
            ),  # dup (case)
            SimpleNamespace(
                prompt="broken", status="error", created_at=now
            ),  # not success
            SimpleNamespace(prompt="  ", status="success", created_at=now),  # empty
            SimpleNamespace(
                prompt="ancient", status="success", created_at=now - timedelta(days=99)
            ),
            SimpleNamespace(
                prompt="/load crew Some Crew", status="success", created_at=now
            ),  # slash command
            SimpleNamespace(
                prompt="Crew generation failed: no credentials",
                status="success",
                created_at=now,
            ),  # system error string
            SimpleNamespace(prompt="run crew", status="success", created_at=now),
        ]
        # LLM logs are read through LLMLogService (execution's domain), not through
        # LLMLogRepository directly.
        svc.log_service = MagicMock()
        svc.log_service.get_logs_paginated_by_group = AsyncMock(side_effect=[rows, []])
        examples = await svc._mine_examples(
            "detect-intent", group(), lookback_days=30, max_examples=10
        )
        assert examples == ["get the news", "run crew"]

    @pytest.mark.asyncio
    async def test_no_group_returns_empty(self):
        svc = PromptOptimizationService(MagicMock())
        assert await svc._mine_examples("detect-intent", None, 30, 10) == []


class TestRegistryResolution:
    @pytest.mark.asyncio
    async def test_a_configured_local_server_is_used(self, monkeypatch):
        """Configuration → MLflow (was MCP_SERVER_ENABLED + MLFLOW_TRACKING_URI)."""
        svc = PromptOptimizationService(MagicMock())
        local_mlflow(monkeypatch, "http://127.0.0.1:5555")
        uri, name = await svc._resolve_registry("detect_intent", group())
        assert uri == "http://127.0.0.1:5555"
        assert name == "kasal_detect_intent_grp1"

    @pytest.mark.asyncio
    async def test_launch_environment_is_not_local_mode(self, monkeypatch):
        svc = PromptOptimizationService(MagicMock())
        local_mlflow(monkeypatch, None)
        monkeypatch.setenv("MCP_SERVER_ENABLED", "true")
        monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5555")
        fake_db = MagicMock()
        fake_db.get_databricks_config = AsyncMock(
            return_value=SimpleNamespace(catalog="main", db_schema="kasal")
        )
        with patch(
            "src.services.databricks.workspace.service.DatabricksService",
            return_value=fake_db,
        ):
            uri, name = await svc._resolve_registry("detect_intent", group())
        assert uri == "databricks-uc"
        assert name == "main.kasal.kasal_detect_intent_grp1"

    @pytest.mark.asyncio
    async def test_managed_without_uc_config_raises(self, monkeypatch):
        svc = PromptOptimizationService(MagicMock())
        local_mlflow(monkeypatch, None)
        fake_db = MagicMock()
        fake_db.get_databricks_config = AsyncMock(return_value=None)
        with (
            patch(
                "src.services.databricks.workspace.service.DatabricksService",
                return_value=fake_db,
            ),
            pytest.raises(ValueError, match="catalog and schema"),
        ):
            await svc._resolve_registry("detect_intent", group())


class TestVisibilityAndApply:
    @pytest.mark.asyncio
    async def test_runs_are_group_scoped(self):
        svc, patches = service()
        with all_patches(patches):
            result = await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=EXAMPLES
                ),
                group("grp1"),
            )
            await run_state_mod._RUNS[result["run_id"]]["task"]
        assert await svc.get_run(result["run_id"], group("other")) is None
        assert await svc.list_runs(group("other")) == []
        assert len(await svc.list_runs(group("grp1"))) == 1

    @pytest.mark.asyncio
    async def test_apply_writes_group_override(self):
        svc, patches = service()
        with all_patches(patches):
            result = await svc.start_optimization(
                PromptOptimizationRequest(
                    template_name="detect_intent", examples=EXAMPLES
                ),
                group(),
            )
            await run_state_mod._RUNS[result["run_id"]]["task"]

        fake_row = SimpleNamespace(id=42)
        fake_template_service = MagicMock()
        fake_template_service.find_by_name_with_group_check = AsyncMock(
            return_value=fake_row
        )
        fake_template_service.update_with_group_check = AsyncMock(
            return_value=SimpleNamespace(id=42)
        )
        with patch.object(
            runs_mod, "TemplateService", return_value=fake_template_service
        ):
            applied = await svc.apply_run(result["run_id"], group())
        assert applied["applied"] is True
        update_args = fake_template_service.update_with_group_check.call_args
        assert update_args.args[0] == 42
        assert update_args.args[1].template == "BETTER TEMPLATE"
        assert (await svc.get_run(result["run_id"], group()))["applied"] is True

    @pytest.mark.asyncio
    async def test_apply_rejects_unfinished_run(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "r1",
                "target_name": "detect_intent",
                "status": "running",
                "group_id": "grp1",
            }
        )
        with pytest.raises(ValueError, match="no completed proposal"):
            await svc.apply_run("r1", group("grp1"))

    @pytest.mark.asyncio
    async def test_apply_rejects_other_groups_run(self):
        svc = PromptOptimizationService(MagicMock())
        repo, _ = attach_run_repo(svc)
        await repo.create(
            {
                "id": "r2",
                "target_name": "detect_intent",
                "status": "completed",
                "optimized_template": "X",
                "group_id": "grp1",
            }
        )
        with pytest.raises(ValueError, match="not found"):
            await svc.apply_run("r2", group("other"))
