"""ExecutionHistoryService read paths: input masking, lookups, outputs and their database errors."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import SQLAlchemyError

from .support import make_log, make_run, make_service


def test_mask_inputs_sensitive_data_empty():
    svc = make_service()
    assert svc._mask_inputs_sensitive_data({}) == {}
    assert svc._mask_inputs_sensitive_data(None) is None


def test_mask_inputs_sensitive_data_with_agents():
    svc = make_service()
    inputs = {
        "agents_yaml": {
            "agent1": {"role": "researcher", "tool_configs": {"api_key": "secret123"}}
        },
        "tasks_yaml": {
            "task1": {
                "description": "do stuff",
                "tool_configs": {"password": "mysecret"},
            }
        },
    }
    result = svc._mask_inputs_sensitive_data(inputs)
    # Should return a copy with masked fields
    assert result is not inputs  # deep copy


def test_mask_inputs_no_tool_configs():
    svc = make_service()
    inputs = {
        "agents_yaml": {"agent1": {"role": "researcher"}},
        "tasks_yaml": {"task1": {"description": "work"}},
    }
    result = svc._mask_inputs_sensitive_data(inputs)
    assert "agents_yaml" in result


@pytest.mark.asyncio
async def test_get_execution_by_id_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=None)
    result = await svc.get_execution_by_id(999)
    assert result is None


@pytest.mark.asyncio
async def test_get_execution_by_id_with_string_result():
    svc = make_service()
    run = make_run()
    run.result = "string result"
    run.__dict__["result"] = "string result"
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=run)

    result = await svc.get_execution_by_id(1)
    assert result is not None


@pytest.mark.asyncio
async def test_get_execution_by_id_with_inputs_yaml():
    svc = make_service()
    run = make_run()
    run.inputs = {
        "agents_yaml": {"agent1": {"role": "r"}},
        "tasks_yaml": {"task1": {"description": "d"}},
    }
    run.__dict__["inputs"] = run.inputs
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=run)

    result = await svc.get_execution_by_id(1)
    assert result is not None


@pytest.mark.asyncio
async def test_get_execution_by_id_db_error():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(
        side_effect=SQLAlchemyError("db err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_execution_by_id(1)


@pytest.mark.asyncio
async def test_get_execution_by_id_generic_error():
    svc = make_service()
    svc.history_repo.get_execution_by_id = AsyncMock(
        side_effect=RuntimeError("generic")
    )
    with pytest.raises(RuntimeError):
        await svc.get_execution_by_id(1)


@pytest.mark.asyncio
async def test_get_execution_by_id_with_tenant_ids():
    svc = make_service()
    run = make_run()
    svc.history_repo.get_execution_by_id = AsyncMock(return_value=run)
    result = await svc.get_execution_by_id(1, tenant_ids=["t1"])
    assert result is not None


@pytest.mark.asyncio
async def test_check_execution_exists_true():
    svc = make_service()
    svc.history_repo.check_execution_exists = AsyncMock(return_value=True)
    assert await svc.check_execution_exists(1) is True


@pytest.mark.asyncio
async def test_check_execution_exists_false():
    svc = make_service()
    svc.history_repo.check_execution_exists = AsyncMock(return_value=False)
    assert await svc.check_execution_exists(999) is False


@pytest.mark.asyncio
async def test_check_execution_exists_db_error():
    svc = make_service()
    svc.history_repo.check_execution_exists = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.check_execution_exists(1)


@pytest.mark.asyncio
async def test_check_execution_exists_generic_error():
    svc = make_service()
    svc.history_repo.check_execution_exists = AsyncMock(side_effect=RuntimeError("err"))
    with pytest.raises(RuntimeError):
        await svc.check_execution_exists(1)


@pytest.mark.asyncio
async def test_get_execution_outputs_no_tenant():
    svc = make_service()
    log = make_log(id=1, execution_id="exec-1")
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(return_value=[log])
    svc.logs_repo.count_by_execution_id = AsyncMock(return_value=1)

    result = await svc.get_execution_outputs("exec-1", tenant_ids=None)
    assert result.total == 1
    assert len(result.outputs) == 1


@pytest.mark.asyncio
async def test_get_execution_outputs_with_tenant_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=None)

    result = await svc.get_execution_outputs("exec-1", tenant_ids=["t1"])
    assert result.total == 0
    assert result.outputs == []


@pytest.mark.asyncio
async def test_get_execution_outputs_with_tenant_found():
    svc = make_service()
    run = make_run()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    log = make_log(id=1, execution_id="exec-1")
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(return_value=[log])
    svc.logs_repo.count_by_execution_id = AsyncMock(return_value=1)

    result = await svc.get_execution_outputs("exec-1", tenant_ids=["t1"])
    assert result.total == 1


@pytest.mark.asyncio
async def test_get_execution_outputs_db_error():
    svc = make_service()
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_execution_outputs("exec-1")


@pytest.mark.asyncio
async def test_get_execution_outputs_generic_error():
    svc = make_service()
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(side_effect=RuntimeError("err"))
    with pytest.raises(RuntimeError):
        await svc.get_execution_outputs("exec-1")


@pytest.mark.asyncio
async def test_get_debug_outputs_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=None)
    result = await svc.get_debug_outputs("exec-1")
    assert result is None


@pytest.mark.asyncio
async def test_get_debug_outputs_success():
    svc = make_service()
    run = make_run()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    log = make_log(id=1, execution_id="exec-1", content="debug output text")
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(return_value=[log])

    result = await svc.get_debug_outputs("exec-1")
    assert result is not None
    assert result.total_outputs == 1


@pytest.mark.asyncio
async def test_get_debug_outputs_empty_content():
    svc = make_service()
    run = make_run()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    log = make_log(id=1, execution_id="exec-1", content=None)
    svc.logs_repo.get_logs_by_execution_id = AsyncMock(return_value=[log])

    result = await svc.get_debug_outputs("exec-1")
    assert result is not None


@pytest.mark.asyncio
async def test_get_debug_outputs_db_error():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_debug_outputs("exec-1")


@pytest.mark.asyncio
async def test_get_execution_by_job_id_not_found():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=None)
    result = await svc.get_execution_by_job_id("no-such")
    assert result is None


@pytest.mark.asyncio
async def test_get_execution_by_job_id_string_result():
    svc = make_service()
    run = make_run()
    run.result = "text result"
    run.__dict__["result"] = "text result"
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    result = await svc.get_execution_by_job_id("some-job")
    assert result is not None


@pytest.mark.asyncio
async def test_get_execution_by_job_id_with_yaml_inputs():
    svc = make_service()
    run = make_run()
    run.inputs = {
        "agents_yaml": {"agent1": {"role": "r"}},
        "tasks_yaml": {"t1": {"description": "d"}},
    }
    run.__dict__["inputs"] = run.inputs
    svc.history_repo.get_execution_by_job_id = AsyncMock(return_value=run)
    result = await svc.get_execution_by_job_id("some-job")
    assert result is not None


@pytest.mark.asyncio
async def test_get_execution_by_job_id_db_error():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_execution_by_job_id("job-1")


@pytest.mark.asyncio
async def test_get_execution_by_job_id_generic_error():
    svc = make_service()
    svc.history_repo.get_execution_by_job_id = AsyncMock(
        side_effect=RuntimeError("err")
    )
    with pytest.raises(RuntimeError):
        await svc.get_execution_by_job_id("job-1")


@pytest.mark.asyncio
async def test_get_execution_history_db_error():
    svc = make_service()
    svc.history_repo.get_execution_history = AsyncMock(
        side_effect=SQLAlchemyError("err")
    )
    with pytest.raises(SQLAlchemyError):
        await svc.get_execution_history()


@pytest.mark.asyncio
async def test_get_execution_history_generic_error():
    svc = make_service()
    svc.history_repo.get_execution_history = AsyncMock(side_effect=RuntimeError("err"))
    with pytest.raises(RuntimeError):
        await svc.get_execution_history()
