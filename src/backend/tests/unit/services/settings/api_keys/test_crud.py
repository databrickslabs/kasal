"""ApiKeysService: construction, lookups by name and create/update/delete."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.api_key import ApiKeyCreate, ApiKeyUpdate
from src.services.settings.api_keys import ApiKeysService

from .support import build_service, make_api_key


class TestInit:
    """Tests for the constructor."""

    def test_init_sets_attributes(self):
        session = AsyncMock()
        with (
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils"),
        ):
            service = ApiKeysService(session, group_id="g1")

        assert service.group_id == "g1"
        assert service.is_async is True
        # The session is KEPT. This asserted `is None` and so pinned the bug that
        # disabled every *_sync helper — see TestTheSyncPathIsWiredUp.
        assert service.session is session
        RepoClass.assert_called_once_with(session)

    def test_init_default_group_id_is_none(self):
        session = AsyncMock()
        with (
            patch("src.services.settings.api_keys.ApiKeyRepository"),
            patch("src.services.settings.api_keys.EncryptionUtils"),
        ):
            service = ApiKeysService(session)

        assert service.group_id is None


class TestFindByName:
    """Tests for the async find_by_name method."""

    @pytest.mark.asyncio
    async def test_find_by_name_returns_key(self):
        service, repo = build_service(group_id="grp_1")
        expected = make_api_key()
        repo.find_by_name = AsyncMock(return_value=expected)

        result = await service.find_by_name("OPENAI_API_KEY")

        repo.find_by_name.assert_awaited_once_with("OPENAI_API_KEY", group_id="grp_1")
        assert result is expected

    @pytest.mark.asyncio
    async def test_find_by_name_returns_none_when_not_found(self):
        service, repo = build_service(group_id="grp_1")
        repo.find_by_name = AsyncMock(return_value=None)

        result = await service.find_by_name("MISSING_KEY")
        assert result is None

    @pytest.mark.asyncio
    async def test_find_by_name_raises_when_no_group_id(self):
        """Security: group_id is mandatory for multi-tenant isolation."""
        service, _repo = build_service(group_id=None)

        with pytest.raises(ValueError, match="SECURITY"):
            await service.find_by_name("OPENAI_API_KEY")

    @pytest.mark.asyncio
    async def test_find_by_name_delegates_to_sync_when_not_async(self):
        """When is_async is False, find_by_name should call find_by_name_sync."""
        service, repo = build_service(group_id="grp_1")
        service.is_async = False
        # Provide a sync session to avoid TypeError in find_by_name_sync
        from sqlalchemy.orm import Session

        service.session = MagicMock(spec=Session)
        expected = make_api_key()
        repo.find_by_name_sync = MagicMock(return_value=expected)

        result = await service.find_by_name("KEY")

        repo.find_by_name_sync.assert_called_once_with("KEY", group_id="grp_1")
        assert result is expected


class TestFindByNameSync:
    """Tests for the synchronous find_by_name_sync method."""

    def test_sync_requires_sync_session(self):
        service, _repo = build_service(group_id="grp_1")
        # Default session on service is None which is not a Session
        with pytest.raises(TypeError, match="synchronous session"):
            service.find_by_name_sync("KEY")

    def test_sync_raises_when_no_group_id(self):
        from sqlalchemy.orm import Session

        service, _repo = build_service(group_id=None)
        service.session = MagicMock(spec=Session)

        with pytest.raises(ValueError, match="SECURITY"):
            service.find_by_name_sync("KEY")

    def test_sync_returns_key_on_success(self):
        from sqlalchemy.orm import Session

        service, repo = build_service(group_id="grp_1")
        service.session = MagicMock(spec=Session)
        expected = make_api_key()
        repo.find_by_name_sync = MagicMock(return_value=expected)

        result = service.find_by_name_sync("OPENAI_API_KEY")

        repo.find_by_name_sync.assert_called_once_with(
            "OPENAI_API_KEY", group_id="grp_1"
        )
        assert result is expected

    def test_sync_returns_none_when_not_found(self):
        from sqlalchemy.orm import Session

        service, repo = build_service(group_id="grp_1")
        service.session = MagicMock(spec=Session)
        repo.find_by_name_sync = MagicMock(return_value=None)

        result = service.find_by_name_sync("MISSING")
        assert result is None


class TestCreateApiKey:
    """Tests for create_api_key."""

    @pytest.mark.asyncio
    async def test_creates_key_with_encrypted_value(self):
        service, repo = build_service(group_id="grp_1")
        created = make_api_key()
        repo.create = AsyncMock(return_value=created)

        data = ApiKeyCreate(
            name="OPENAI_API_KEY", value="sk-abc123", description="OpenAI"
        )

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "encrypted_sk"
            result = await service.create_api_key(
                data, created_by_email="user@example.com"
            )

        EU.encrypt_value.assert_called_once_with("sk-abc123")
        repo.create.assert_awaited_once()
        call_dict = repo.create.call_args[0][0]
        assert call_dict["name"] == "OPENAI_API_KEY"
        assert call_dict["encrypted_value"] == "encrypted_sk"
        assert call_dict["description"] == "OpenAI"
        assert call_dict["group_id"] == "grp_1"
        assert call_dict["created_by_email"] == "user@example.com"
        # The returned object should have the plaintext value set for the response
        assert result.value == "sk-abc123"

    @pytest.mark.asyncio
    async def test_creates_key_with_empty_description_when_none(self):
        service, repo = build_service()
        created = make_api_key()
        repo.create = AsyncMock(return_value=created)

        data = ApiKeyCreate(name="KEY", value="v1")  # description defaults to None

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "enc"
            await service.create_api_key(data)

        call_dict = repo.create.call_args[0][0]
        assert call_dict["description"] == ""

    @pytest.mark.asyncio
    async def test_creates_key_without_email(self):
        service, repo = build_service()
        created = make_api_key()
        repo.create = AsyncMock(return_value=created)
        data = ApiKeyCreate(name="K", value="v")

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "enc"
            await service.create_api_key(data)

        call_dict = repo.create.call_args[0][0]
        assert call_dict["created_by_email"] is None


class TestUpdateApiKey:
    """Tests for update_api_key."""

    @pytest.mark.asyncio
    async def test_updates_existing_key(self):
        service, repo = build_service(group_id="grp_1")
        existing = make_api_key(id=42)
        repo.find_by_name = AsyncMock(return_value=existing)
        updated = make_api_key(id=42)
        repo.update = AsyncMock(return_value=updated)

        data = ApiKeyUpdate(value="new-secret", description="updated desc")

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "enc_new"
            result = await service.update_api_key("OPENAI_API_KEY", data)

        EU.encrypt_value.assert_called_once_with("new-secret")
        repo.update.assert_awaited_once()
        update_id, update_dict = repo.update.call_args[0]
        assert update_id == 42
        assert update_dict["encrypted_value"] == "enc_new"
        assert update_dict["description"] == "updated desc"
        assert result.value == "new-secret"

    @pytest.mark.asyncio
    async def test_updates_key_without_description(self):
        """When description is None, the update dict should NOT include description."""
        service, repo = build_service(group_id="grp_1")
        existing = make_api_key(id=10)
        repo.find_by_name = AsyncMock(return_value=existing)
        updated_obj = make_api_key(id=10)
        repo.update = AsyncMock(return_value=updated_obj)

        data = ApiKeyUpdate(value="new-val")  # description=None by default

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "enc"
            await service.update_api_key("KEY", data)

        _, update_dict = repo.update.call_args[0]
        assert "description" not in update_dict

    @pytest.mark.asyncio
    async def test_update_returns_none_when_key_not_found(self):
        service, repo = build_service(group_id="grp_1")
        repo.find_by_name = AsyncMock(return_value=None)

        data = ApiKeyUpdate(value="val")
        result = await service.update_api_key("MISSING", data)

        assert result is None
        repo.update.assert_not_awaited()


class TestDeleteApiKey:
    """Tests for delete_api_key."""

    @pytest.mark.asyncio
    async def test_deletes_existing_key(self):
        service, repo = build_service(group_id="grp_1")
        existing = make_api_key(id=7)
        repo.find_by_name = AsyncMock(return_value=existing)
        repo.delete = AsyncMock(return_value=True)

        result = await service.delete_api_key("OPENAI_API_KEY")

        repo.delete.assert_awaited_once_with(7)
        assert result is True

    @pytest.mark.asyncio
    async def test_delete_returns_false_when_key_not_found(self):
        service, repo = build_service(group_id="grp_1")
        repo.find_by_name = AsyncMock(return_value=None)

        result = await service.delete_api_key("MISSING")

        assert result is False
        repo.delete.assert_not_awaited()
