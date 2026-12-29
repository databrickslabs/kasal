"""MLflowService: judge-model resolution and the enable/disable toggles."""

import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.services.mlflow.service import MLflowService

from .support import make_service


class TestResolveJudgeModel:
    @pytest.mark.asyncio
    async def test_databricks_provider_adds_prefix(self):
        svc = make_service()
        svc.repo.get_evaluation_judge_model = AsyncMock(return_value="my-model")
        svc.model_config_service.get_model_config = AsyncMock(
            return_value={"provider": "databricks"}
        )
        result = await svc._resolve_judge_model()
        assert result == "databricks/my-model"

    @pytest.mark.asyncio
    async def test_non_databricks_provider_returns_as_is(self):
        svc = make_service()
        svc.repo.get_evaluation_judge_model = AsyncMock(return_value="openai-model")
        svc.model_config_service.get_model_config = AsyncMock(
            return_value={"provider": "openai"}
        )
        result = await svc._resolve_judge_model()
        assert result == "openai-model"

    @pytest.mark.asyncio
    async def test_uses_provided_model_directly(self):
        svc = make_service()
        svc.model_config_service.get_model_config = AsyncMock(
            return_value={"provider": "databricks"}
        )
        result = await svc._resolve_judge_model(
            configured_judge_model="my-custom-model"
        )
        assert result.startswith("databricks/")

    @pytest.mark.asyncio
    async def test_falls_back_to_default_when_none_configured(self):
        svc = make_service()
        svc.repo.get_evaluation_judge_model = AsyncMock(return_value=None)
        with patch.dict("os.environ", {}, clear=True):
            svc.model_config_service.get_model_config = AsyncMock(
                return_value={"provider": "databricks"}
            )
            result = await svc._resolve_judge_model()
        assert "databricks-claude-sonnet-4" in result

    @pytest.mark.asyncio
    async def test_strips_uri_scheme_prefix(self):
        svc = make_service()
        svc.model_config_service.get_model_config = AsyncMock(
            return_value={"provider": "databricks"}
        )
        result = await svc._resolve_judge_model("endpoints://my-endpoint")
        assert "my-endpoint" in result

    @pytest.mark.asyncio
    async def test_handles_model_config_exception(self):
        svc = make_service()
        svc.repo.get_evaluation_judge_model = AsyncMock(return_value="fallback-model")
        svc.model_config_service.get_model_config = AsyncMock(
            side_effect=Exception("config error")
        )
        result = await svc._resolve_judge_model()
        assert "fallback-model" in result


@pytest.mark.asyncio
async def test_resolve_judge_model_defaults_to_databricks_prefixed():
    session = AsyncMock()
    svc = MLflowService(session, group_id="g1")
    # repo returns None -> env missing -> default model key
    svc.repo.get_evaluation_judge_model = AsyncMock(return_value=None)
    # model config resolves provider as databricks
    svc.model_config_service.get_model_config = AsyncMock(
        return_value={"provider": "databricks"}
    )
    out = await svc._resolve_judge_model(None)
    assert out.startswith("databricks/")
    assert "databricks-claude-sonnet-4" in out


@pytest.mark.asyncio
async def test_resolve_judge_model_non_databricks_as_is():
    session = AsyncMock()
    svc = MLflowService(session, group_id="g1")
    svc.model_config_service.get_model_config = AsyncMock(
        return_value={"provider": "openai"}
    )
    out = await svc._resolve_judge_model("gpt-4o")
    assert out == "gpt-4o"


@pytest.mark.asyncio
async def test_resolve_judge_model_paths(monkeypatch):
    svc = MLflowService(session=SimpleNamespace(), group_id="g1")
    # model_config_service mocked
    svc.repo = AsyncMock()
    svc.model_config_service = SimpleNamespace(
        get_model_config=AsyncMock(return_value={"provider": "databricks"})
    )

    # No configured model -> default databricks-claude-sonnet-4 -> adds databricks/
    svc.repo.get_evaluation_judge_model = AsyncMock(return_value=None)
    if "MLFLOW_EVAL_JUDGE_MODEL" in os.environ:
        del os.environ["MLFLOW_EVAL_JUDGE_MODEL"]
    model = await svc._resolve_judge_model()
    assert model.startswith("databricks/")

    # Non-databricks provider -> return normalized key without provider prefix
    svc.model_config_service.get_model_config = AsyncMock(
        return_value={"provider": "openai"}
    )
    model2 = await svc._resolve_judge_model("endpoints://foo")
    assert model2 == "foo"


@pytest.mark.asyncio
async def test_resolve_judge_model_fallback_on_exception(monkeypatch):
    svc = MLflowService(session=SimpleNamespace(), group_id="g1")
    svc.repo = AsyncMock()
    # Force model_config_service to raise so fallback kicks in
    svc.model_config_service = SimpleNamespace(
        get_model_config=AsyncMock(side_effect=Exception("x"))
    )

    model = await svc._resolve_judge_model("foo/bar")
    assert model == "databricks/bar"


class TestToggleMethods:
    @pytest.mark.asyncio
    async def test_is_evaluation_enabled(self):
        svc = make_service()
        svc.repo.is_evaluation_enabled = AsyncMock(return_value=True)
        assert await svc.is_evaluation_enabled() is True

    @pytest.mark.asyncio
    async def test_set_evaluation_enabled(self):
        svc = make_service()
        svc.repo.set_evaluation_enabled = AsyncMock(return_value=True)
        assert await svc.set_evaluation_enabled(True) is True

    @pytest.mark.asyncio
    async def test_set_enabled_returns_ok(self):
        svc = make_service()
        svc.repo.set_enabled = AsyncMock(return_value=True)
        assert await svc.set_enabled(False) is True
