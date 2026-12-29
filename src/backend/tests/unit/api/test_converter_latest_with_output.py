"""
Unit tests for GET /api/converters/history/latest-with-output.

One call returns the newest row of a run (optionally the newest one carrying
output under a key), with output_data projected to the requested keys. The
payload-size test compares the full row (what a caller downloaded by id before)
with the projected row this call returns.
"""

import json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from src.api.converter_router import get_converter_service, router
from src.core.exception_handlers import kasal_error_handler
from src.core.exceptions import KasalError
from src.schemas.conversion import ConversionHistoryResponse
from src.services.powerbi.conversions import ConverterService

YAML_PAYLOAD = {"mv_otc": "version: '1.1'\n" + "measures:\n" * 40000}
SQL_PAYLOAD = {"mv_otc": "CREATE VIEW v AS SELECT " + "x" * 200000}
URL = "/api/converters/history/latest-with-output"


def _row(row_id=7, output_data=None, target_format="uc_metrics"):
    now = datetime(2026, 12, 15, 6, 43, 0)
    return SimpleNamespace(
        id=row_id,
        source_format="powerbi",
        target_format=target_format,
        status="success",
        execution_id="run-1",
        job_id=None,
        input_data=None,
        output_data=output_data,
        output_summary="summary",
        configuration=None,
        measure_count=3,
        error_message=None,
        warnings=None,
        execution_time_ms=10,
        converter_version=None,
        group_id="group-1",
        created_by_email="user@example.com",
        created_at=now,
        updated_at=now,
        extra_metadata=None,
    )


@pytest.fixture
def repo():
    return AsyncMock()


@pytest.fixture
def service(repo):
    svc = ConverterService(
        AsyncMock(),
        group_context=SimpleNamespace(
            primary_group_id="group-1", group_ids=["group-1"], group_email=None
        ),
    )
    svc.history_repo = repo
    return svc


@pytest.fixture
def client(service):
    app = FastAPI()
    app.include_router(router)
    app.add_exception_handler(KasalError, kasal_error_handler)
    app.dependency_overrides[get_converter_service] = lambda: service
    return TestClient(app)


def test_returns_newest_row_with_projected_output(client, repo):
    repo.find_newest_with_output.return_value = _row(
        output_data={"yaml": YAML_PAYLOAD, "sql": SQL_PAYLOAD, "stats": {"n": 1}}
    )

    response = client.get(
        URL,
        params={
            "execution_id": "run-1",
            "target_format": "uc_metrics",
            "has_output": "yaml",
            "output_fields": "yaml,stats",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == 7
    assert set(body["output_data"]) == {"yaml", "stats"}
    repo.find_newest_with_output.assert_awaited_once_with(
        "run-1",
        group_id="group-1",
        target_format="uc_metrics",
        has_output=["yaml"],
    )


def test_returns_null_when_no_row_qualifies(client, repo):
    repo.find_newest_with_output.return_value = None

    response = client.get(URL, params={"execution_id": "run-1", "has_output": "yaml"})

    assert response.status_code == 200
    assert response.json() is None


def test_omitted_output_fields_returns_whole_output(client, repo):
    repo.find_newest_with_output.return_value = _row(
        output_data={"yaml": {"a": 1}, "sql": {"b": 2}}
    )

    response = client.get(URL, params={"execution_id": "run-1"})

    assert set(response.json()["output_data"]) == {"yaml", "sql"}
    repo.find_newest_with_output.assert_awaited_once_with(
        "run-1", group_id="group-1", target_format=None, has_output=None
    )


@pytest.mark.parametrize(
    "params, detail",
    [
        ({"execution_id": "run-1", "has_output": "yaml;drop"}, "Invalid output key"),
        ({"execution_id": "run-1", "output_fields": "1bad"}, "Invalid output key"),
        ({"execution_id": "run-1", "has_output": " , "}, "must name at least one"),
    ],
)
def test_invalid_output_keys_are_rejected(client, repo, params, detail):
    response = client.get(URL, params=params)

    assert response.status_code == 400
    assert detail in response.json()["detail"]
    repo.find_newest_with_output.assert_not_called()


def test_execution_id_is_required(client, repo):
    response = client.get(URL)

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_without_tenant_returns_null_without_querying(repo):
    svc = ConverterService(
        AsyncMock(),
        group_context=SimpleNamespace(
            primary_group_id=None, group_ids=[], group_email=None
        ),
    )
    svc.history_repo = repo

    result = await svc.get_latest_history_with_output("run-1", has_output=["yaml"])

    assert result is None
    repo.find_newest_with_output.assert_not_called()


@pytest.mark.asyncio
async def test_projection_cuts_payload_bytes_against_full_row(service, repo):
    """
    Before: a caller that needed only the YAML read the whole row by id
    (output_data and input_data). After: one call returns only the YAML.
    """
    input_payload = {"measures": [{"dax": "SUM(t[a])"}], "other": "z" * 300000}
    full_row = _row(
        output_data={"yaml": YAML_PAYLOAD, "sql": SQL_PAYLOAD, "stats": {"n": 1}},
    )
    full_row.input_data = input_payload
    repo.find_newest_with_output.return_value = full_row

    before_bytes = len(
        ConversionHistoryResponse.model_validate(full_row).model_dump_json().encode()
    )
    projected = await service.get_latest_history_with_output(
        "run-1",
        target_format="uc_metrics",
        has_output=["yaml"],
        output_fields=["yaml"],
        include_input_data=False,
    )
    after_bytes = len(projected.model_dump_json().encode())

    yaml_bytes = len(json.dumps(YAML_PAYLOAD).encode())
    sql_bytes = len(json.dumps(SQL_PAYLOAD).encode())
    input_bytes = len(json.dumps(input_payload).encode())
    assert set(projected.output_data) == {"yaml"}
    assert projected.input_data is None
    assert after_bytes < before_bytes
    assert after_bytes <= yaml_bytes + 1024  # the row envelope is small
    assert before_bytes - after_bytes >= sql_bytes + input_bytes - 1024


@pytest.mark.asyncio
async def test_input_fields_keeps_only_the_named_input_keys(service, repo):
    full_row = _row(output_data={"yaml": {"a": 1}})
    full_row.input_data = {"measures": [{"dax": "x"}], "other": "z" * 1000}
    repo.find_newest_with_output.return_value = full_row

    projected = await service.get_latest_history_with_output(
        "run-1", input_fields=["measures"]
    )

    assert projected.input_data == {"measures": [{"dax": "x"}]}


def test_router_passes_input_options_through(client, repo):
    repo.find_newest_with_output.return_value = _row(output_data={"yaml": {"a": 1}})

    response = client.get(
        URL,
        params={
            "execution_id": "run-1",
            "include_input_data": "false",
        },
    )

    assert response.status_code == 200
    assert response.json()["input_data"] is None


def test_router_rejects_invalid_input_fields(client, repo):
    response = client.get(URL, params={"execution_id": "run-1", "input_fields": "a b"})

    assert response.status_code == 400
    repo.find_newest_with_output.assert_not_called()
