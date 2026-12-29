"""Where a Lakebase connection points: the provisioned instance, else the project.

Regression: a provisioned instance that reported AVAILABLE with no
``read_write_dns`` used to produce ``postgresql+asyncpg://user:placeholder@None:5432``
— a URL whose host is the string "None", which then failed as a DNS error far
from its cause. It now fails where the autoscaling path already did, with
"No endpoint found", before any username lookup or token mint.
"""

import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from databricks.sdk.service.postgres import Endpoint, EndpointHosts, EndpointStatus

from src.db import lakebase_endpoints, lakebase_errors
from src.db import lakebase_session as _mod


@pytest.fixture
def factory():
    return _mod.LakebaseSessionFactory(
        instance_name="test-inst", user_email="u@example.com"
    )


@pytest.mark.asyncio
async def test_a_provisioned_instance_without_dns_is_refused(factory):
    mock_w = MagicMock()
    inst = MagicMock()
    inst.state = "AVAILABLE"
    inst.read_write_dns = None
    mock_w.database.get_database_instance.return_value = inst
    factory._get_workspace_client = AsyncMock(return_value=mock_w)

    with patch.dict(os.environ, {"DATABRICKS_CLIENT_ID": "spn-id"}):
        with pytest.raises(ValueError, match="No endpoint found"):
            await factory.get_connection_string()

    mock_w.database.generate_database_credential.assert_not_called()
    mock_w.postgres.list_endpoints.assert_not_called()


def test_first_endpoint_host_skips_endpoints_without_a_host():
    endpoints = [
        Endpoint(status=None),
        Endpoint(status=EndpointStatus(hosts=None)),
        Endpoint(status=EndpointStatus(hosts=EndpointHosts(host=""))),
        Endpoint(status=EndpointStatus(hosts=EndpointHosts(host="ep.example.com"))),
        Endpoint(status=EndpointStatus(hosts=EndpointHosts(host="late.example.com"))),
    ]

    assert lakebase_endpoints.first_endpoint_host(endpoints) == "ep.example.com"
    assert lakebase_endpoints.first_endpoint_host(endpoints[:3]) is None


def test_error_predicates_keep_their_lakebase_session_import_path():
    """db.loop_operations and the flow runner import these from lakebase_session."""
    for name in (
        "_is_disposed_connection_error",
        "_is_not_found",
        "_is_request_outcome",
        "_looks_like_auth_error",
    ):
        assert getattr(_mod, name) is getattr(lakebase_errors, name)
