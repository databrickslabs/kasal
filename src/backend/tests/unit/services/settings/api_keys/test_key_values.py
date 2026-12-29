"""ApiKeysService: key metadata, decrypted values, provider keys and edge cases."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.schemas.api_key import ApiKeyCreate, ApiKeyUpdate
from src.services.settings.api_keys import ApiKeysService

from .support import build_service, make_api_key, mock_routed_scoped_session


class TestGetApiKeysMetadata:
    """Tests for get_api_keys_metadata."""

    @pytest.mark.asyncio
    async def test_returns_set_status_for_key_with_value(self):
        service, repo = build_service(group_id="grp_1")
        key = make_api_key(encrypted_value="some_encrypted_data")
        repo.find_all = AsyncMock(return_value=[key])

        result = await service.get_api_keys_metadata()

        assert result[0].value == "Set"

    @pytest.mark.asyncio
    async def test_returns_not_set_for_empty_encrypted_value(self):
        service, repo = build_service(group_id="grp_1")
        key = make_api_key(encrypted_value="")
        repo.find_all = AsyncMock(return_value=[key])

        result = await service.get_api_keys_metadata()

        assert result[0].value == "Not set"

    @pytest.mark.asyncio
    async def test_returns_not_set_for_none_encrypted_value(self):
        service, repo = build_service(group_id="grp_1")
        key = make_api_key(encrypted_value=None)
        repo.find_all = AsyncMock(return_value=[key])

        result = await service.get_api_keys_metadata()

        assert result[0].value == "Not set"

    @pytest.mark.asyncio
    async def test_returns_not_set_for_whitespace_encrypted_value(self):
        service, repo = build_service(group_id="grp_1")
        key = make_api_key(encrypted_value="   ")
        repo.find_all = AsyncMock(return_value=[key])

        result = await service.get_api_keys_metadata()

        assert result[0].value == "Not set"

    @pytest.mark.asyncio
    async def test_metadata_filters_by_group(self):
        service, repo = build_service(group_id="grp_2")
        repo.find_all = AsyncMock(return_value=[])

        await service.get_api_keys_metadata()

        repo.find_all.assert_awaited_once_with(group_id="grp_2")


class TestGetApiKeyValue:
    """Tests for the classmethod get_api_key_value."""

    @pytest.mark.asyncio
    async def test_returns_decrypted_value(self):
        fake_key = make_api_key(encrypted_value="enc_val")
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils") as EU,
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=fake_key)
            RepoClass.return_value = repo_mock
            EU.decrypt_value.return_value = "plain_value"

            result = await ApiKeysService.get_api_key_value(
                key_name="OPENAI_API_KEY", group_id="grp_1"
            )

        assert result == "plain_value"

    @pytest.mark.asyncio
    async def test_raises_when_no_group_id(self):
        with pytest.raises(ValueError, match="SECURITY"):
            await ApiKeysService.get_api_key_value(key_name="K", group_id=None)

    @pytest.mark.asyncio
    async def test_returns_none_when_key_not_found(self):
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils"),
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=None)
            RepoClass.return_value = repo_mock

            result = await ApiKeysService.get_api_key_value(
                key_name="MISSING", group_id="grp_1"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_on_decryption_error(self):
        fake_key = make_api_key(encrypted_value="bad")
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils") as EU,
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=fake_key)
            RepoClass.return_value = repo_mock
            EU.decrypt_value.side_effect = Exception("bad cipher")

            result = await ApiKeysService.get_api_key_value(
                key_name="K", group_id="grp_1"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_handles_string_as_first_argument(self):
        """When db is passed as a string, it is treated as key_name."""
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils") as EU,
        ):
            repo_mock = AsyncMock()
            fake_key = make_api_key(encrypted_value="enc")
            repo_mock.find_by_name = AsyncMock(return_value=fake_key)
            RepoClass.return_value = repo_mock
            EU.decrypt_value.return_value = "decrypted"

            # Pass a string as the `db` positional argument
            result = await ApiKeysService.get_api_key_value(
                "MY_KEY_NAME", group_id="grp_1"
            )

        assert result == "decrypted"
        # The find_by_name should have been called with key_name="MY_KEY_NAME"
        repo_mock.find_by_name.assert_awaited_once_with("MY_KEY_NAME", group_id="grp_1")


class TestGetProviderApiKey:
    """Tests for the classmethod get_provider_api_key."""

    @pytest.mark.asyncio
    async def test_returns_decrypted_key(self):
        fake_key = make_api_key(encrypted_value="enc_openai")
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils") as EU,
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=fake_key)
            RepoClass.return_value = repo_mock
            EU.decrypt_value.return_value = "sk-plain"

            result = await ApiKeysService.get_provider_api_key(
                "openai", group_id="grp_1"
            )

        assert result == "sk-plain"
        repo_mock.find_by_name.assert_awaited_once_with(
            "OPENAI_API_KEY", group_id="grp_1"
        )

    @pytest.mark.asyncio
    async def test_raises_when_no_group_id(self):
        with pytest.raises(ValueError, match="SECURITY"):
            await ApiKeysService.get_provider_api_key("openai", group_id=None)

    @pytest.mark.asyncio
    async def test_returns_none_when_key_not_found(self):
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils"),
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=None)
            RepoClass.return_value = repo_mock

            result = await ApiKeysService.get_provider_api_key(
                "openai", group_id="grp_1"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_on_decryption_error(self):
        fake_key = make_api_key(encrypted_value="bad")
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils") as EU,
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=fake_key)
            RepoClass.return_value = repo_mock
            EU.decrypt_value.side_effect = Exception("cipher error")

            result = await ApiKeysService.get_provider_api_key(
                "openai", group_id="grp_1"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_on_outer_exception(self):
        """Test the outer try/except that catches session factory errors."""
        factory_mock = MagicMock(side_effect=Exception("session factory broke"))

        with patch("src.db.session.routed_scoped_session", factory_mock):
            result = await ApiKeysService.get_provider_api_key(
                "openai", group_id="grp_1"
            )

        assert result is None

    @pytest.mark.asyncio
    async def test_uppercases_provider_name(self):
        """Verify provider name is uppercased when building key_name."""
        factory_mock, mock_session = mock_routed_scoped_session()

        with (
            patch("src.db.session.routed_scoped_session", factory_mock),
            patch("src.services.settings.api_keys.ApiKeyRepository") as RepoClass,
            patch("src.services.settings.api_keys.EncryptionUtils"),
        ):
            repo_mock = AsyncMock()
            repo_mock.find_by_name = AsyncMock(return_value=None)
            RepoClass.return_value = repo_mock

            await ApiKeysService.get_provider_api_key("deepseek", group_id="g1")

        repo_mock.find_by_name.assert_awaited_once_with(
            "DEEPSEEK_API_KEY", group_id="g1"
        )


class TestEdgeCases:
    """Cross-cutting edge case tests."""

    @pytest.mark.asyncio
    async def test_create_then_update_preserves_group(self):
        """Verify group_id flows through create and update paths correctly."""
        service, repo = build_service(group_id="tenant_A")
        created = make_api_key(id=99, group_id="tenant_A")
        repo.create = AsyncMock(return_value=created)
        repo.find_by_name = AsyncMock(return_value=created)
        repo.update = AsyncMock(return_value=created)

        with patch("src.services.settings.api_keys.EncryptionUtils") as EU:
            EU.encrypt_value.return_value = "enc"
            await service.create_api_key(ApiKeyCreate(name="K", value="v"))
            create_dict = repo.create.call_args[0][0]
            assert create_dict["group_id"] == "tenant_A"

            await service.update_api_key("K", ApiKeyUpdate(value="v2"))
            repo.find_by_name.assert_awaited_with("K", group_id="tenant_A")

    @pytest.mark.asyncio
    async def test_metadata_with_mixed_values(self):
        """Metadata correctly distinguishes set vs not-set keys."""
        service, repo = build_service(group_id="grp_1")
        keys = [
            make_api_key(id=1, encrypted_value="has_value"),
            make_api_key(id=2, encrypted_value=""),
            make_api_key(id=3, encrypted_value=None),
            make_api_key(id=4, encrypted_value="  "),
        ]
        repo.find_all = AsyncMock(return_value=keys)

        result = await service.get_api_keys_metadata()

        assert result[0].value == "Set"
        assert result[1].value == "Not set"
        assert result[2].value == "Not set"
        assert result[3].value == "Not set"

    @pytest.mark.asyncio
    async def test_delete_then_find_returns_false(self):
        """After deleting a key, finding it should return None."""
        service, repo = build_service(group_id="grp_1")
        existing = make_api_key(id=5)
        # First call returns the key (for delete), second returns None (for find)
        repo.find_by_name = AsyncMock(side_effect=[existing, None])
        repo.delete = AsyncMock(return_value=True)

        deleted = await service.delete_api_key("K")
        assert deleted is True

        found = await service.find_by_name("K")
        assert found is None
