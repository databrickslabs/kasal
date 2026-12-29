"""MCPService listing, enabling and deleting servers."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.schemas.mcp import MCPTestConnectionRequest
from src.services.mcp.mcp_client.service import MCPService

from .support import SYSADMIN, WS1, mk_server, mk_settings


@pytest.mark.asyncio
async def test_get_all_servers_effective_enabled_only_filter():
    """Regression: enabled_only=True excludes disabled servers; default keeps them."""
    svc = MCPService(session=SimpleNamespace())
    svc.server_repository = AsyncMock()

    enabled = mk_server(id=1, name="on", group_id=None, enabled=True)
    disabled = mk_server(id=2, name="off", group_id=None, enabled=False)
    svc.server_repository.list_for_group_scope = AsyncMock(
        return_value=[enabled, disabled]
    )

    # Default (enabled_only=False): both enabled and disabled are returned
    out_all = await svc.get_all_servers_effective(group_id=None)
    assert out_all.count == 2
    assert {s.name for s in out_all.servers} == {"on", "off"}

    # enabled_only=True: disabled server is filtered out
    out_enabled = await svc.get_all_servers_effective(group_id=None, enabled_only=True)
    assert out_enabled.count == 1
    assert [s.name for s in out_enabled.servers] == ["on"]


@pytest.mark.asyncio
async def test_get_servers_by_names_and_group_aware(monkeypatch):
    svc = MCPService(session=SimpleNamespace())
    svc.server_repository = AsyncMock()

    # decrypt happy path
    from src.services.mcp.mcp_client import service as module

    monkeypatch.setattr(
        module.EncryptionUtils, "decrypt_value", lambda v: "dec", raising=True
    )

    s1 = mk_server(id=1, name="a", group_id=None, encrypted_api_key="enc")
    s2 = mk_server(id=2, name="b", group_id=None, encrypted_api_key=None)
    svc.server_repository.find_by_names = AsyncMock(return_value=[s1, s2])
    out = await svc.get_servers_by_names(["a", "b"])
    assert [o.api_key for o in out] == ["dec", ""]

    # group aware dedup + decrypt
    s1g = mk_server(id=3, name="a", group_id="g1", encrypted_api_key="encg")
    svc.server_repository.find_by_names_group_scope = AsyncMock(return_value=[s1, s1g])
    out2 = await svc.get_servers_by_names_group_aware(["a"], group_id="g1")
    assert len(out2) == 1 and out2[0].group_id == "g1" and out2[0].api_key == "dec"


@pytest.mark.asyncio
async def test_enable_server_for_group_paths(monkeypatch):
    svc = MCPService(session=SimpleNamespace())
    svc.server_repository = AsyncMock()

    # not found
    svc.server_repository.get = AsyncMock(return_value=None)
    with pytest.raises(Exception) as ei:
        await svc.enable_server_for_group(99, "g1")
    assert getattr(ei.value, "status_code", None) == 404

    # already group-scoped: update and decrypt
    base_g = mk_server(id=5, name="x", group_id="g1", encrypted_api_key="enc")
    svc.server_repository.get = AsyncMock(return_value=base_g)
    svc.server_repository.update = AsyncMock(return_value=base_g)
    from src.services.mcp.mcp_client import service as module

    monkeypatch.setattr(
        module.EncryptionUtils, "decrypt_value", lambda v: "decg", raising=True
    )
    out = await svc.enable_server_for_group(5, "g1")
    # Keys are write-only at the API — stored, never echoed back.
    assert out.api_key == "" and out.has_api_key and out.enabled is True

    # existing group override by name -> update existing, disable base
    base = mk_server(id=6, name="x", group_id=None, encrypted_api_key="enc")
    svc.server_repository.get = AsyncMock(return_value=base)
    existing = mk_server(id=7, name="x", group_id="g1", encrypted_api_key="enc2")
    svc.server_repository.find_by_name_and_group = AsyncMock(return_value=existing)
    svc.server_repository.update = AsyncMock(side_effect=[existing, base])
    monkeypatch.setattr(
        module.EncryptionUtils, "decrypt_value", lambda v: "dec2", raising=True
    )
    out2 = await svc.enable_server_for_group(6, "g1")
    assert out2.id == 7 and out2.api_key == ""

    # no existing -> create and disable base
    svc.server_repository.get = AsyncMock(return_value=base)
    svc.server_repository.find_by_name_and_group = AsyncMock(return_value=None)
    created = mk_server(id=8, name="x", group_id="g1", encrypted_api_key="enc3")
    svc.server_repository.create = AsyncMock(return_value=created)
    svc.server_repository.update = AsyncMock(return_value=base)
    monkeypatch.setattr(
        module.EncryptionUtils, "decrypt_value", lambda v: "dec3", raising=True
    )
    out3 = await svc.enable_server_for_group(6, "g1")
    assert out3.id == 8 and out3.api_key == ""


@pytest.mark.asyncio
async def test_settings_and_test_connection_shim():
    svc = MCPService(session=SimpleNamespace())
    svc.settings_repository = AsyncMock()

    # get settings
    s = mk_settings(id=1, global_enabled=True)
    svc.settings_repository.get_settings = AsyncMock(return_value=s)
    out = await svc.get_settings()
    assert out.global_enabled is True

    # update settings
    svc.settings_repository.update = AsyncMock(return_value=s)
    out2 = await svc.update_settings(
        SimpleNamespace(model_dump=lambda: {"global_enabled": False})
    )
    assert out2.global_enabled is True

    # test_connection for unsupported type (no network)
    req = MCPTestConnectionRequest(
        server_url="https://example.com", api_key="k", server_type="unknown"
    )
    res = await svc.test_connection(req)
    assert res.success is False and "Unsupported" in res.message


@pytest.mark.asyncio
async def test_delete_server_cascades_overrides_for_global_base():
    """Deleting a GLOBAL (base, group_id=None) server hard-deletes the per-workspace
    override rows for that name so the deletion propagates to every workspace."""
    svc = MCPService(session=SimpleNamespace())
    svc.server_repository = AsyncMock()
    base = mk_server(id=5, name="shared", group_id=None)
    svc.server_repository.get = AsyncMock(return_value=base)
    svc.server_repository.delete = AsyncMock()
    svc.server_repository.delete_overrides_by_name = AsyncMock(return_value=2)

    ok = await svc.delete_server(5, SYSADMIN)

    assert ok is True
    svc.server_repository.delete.assert_awaited_once_with(5)
    svc.server_repository.delete_overrides_by_name.assert_awaited_once_with("shared")


@pytest.mark.asyncio
async def test_delete_server_workspace_row_does_not_cascade():
    """Deleting a WORKSPACE-scoped row (group_id set) deletes only itself."""
    svc = MCPService(session=SimpleNamespace())
    svc.server_repository = AsyncMock()
    ws = mk_server(id=7, name="shared", group_id="ws1")
    svc.server_repository.get = AsyncMock(return_value=ws)
    svc.server_repository.delete = AsyncMock()
    svc.server_repository.delete_overrides_by_name = AsyncMock()

    ok = await svc.delete_server(7, WS1)

    assert ok is True
    svc.server_repository.delete.assert_awaited_once_with(7)
    svc.server_repository.delete_overrides_by_name.assert_not_awaited()
