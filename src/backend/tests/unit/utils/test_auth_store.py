"""The auth store port: registration, and the fail-closed error when none is registered."""

import pytest

from src.utils import auth_store as port


class _FakeStore:
    async def workspace_settings(self):
        return None

    async def pat_for_group(self, group_id):
        return None

    async def memberships(self, email):
        return None, []


def test_an_unregistered_process_raises_naming_the_fix(no_auth_store):
    with pytest.raises(port.AuthStoreNotRegistered) as exc_info:
        port.auth_store()
    assert "register_service_auth_store" in str(exc_info.value)


def test_the_error_is_a_runtime_error_not_a_value_error(no_auth_store):
    """Callers that map ValueError to a 403 must not catch this one by accident."""
    assert issubclass(port.AuthStoreNotRegistered, RuntimeError)
    assert not issubclass(port.AuthStoreNotRegistered, ValueError)


def test_a_registered_store_is_returned(no_auth_store):
    store = _FakeStore()
    port.register_auth_store(store)
    assert port.auth_store() is store


def test_clear_forgets_the_registration(no_auth_store):
    port.register_auth_store(_FakeStore())
    port.clear_auth_store()
    assert port.registered_auth_store() is None
    with pytest.raises(port.AuthStoreNotRegistered):
        port.auth_store()


def test_the_port_imports_nothing_from_the_database_or_services():
    """utils is the bottom layer: the port must stay a leaf."""
    import pathlib

    source = pathlib.Path(port.__file__).read_text()
    assert "from src.db" not in source
    assert "from src.services" not in source
    assert "import src.db" not in source
    assert "import src.services" not in source
