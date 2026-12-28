"""Reading the Lakebase config row, deciding whether Lakebase is on, and activating it in a subprocess."""

import json
import os
import sqlite3
import tempfile
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


class TestGetLakebaseConfigFromDb:
    """Tests for get_lakebase_config_from_db (reads directly from SQLite)."""

    @pytest.fixture
    def tmp_db(self, tmp_path):
        """Create a temp SQLite DB with a database_configs table."""
        db_file = tmp_path / "app.db"
        conn = sqlite3.connect(str(db_file))
        conn.execute("CREATE TABLE database_configs (key TEXT PRIMARY KEY, value TEXT)")
        conn.commit()
        conn.close()
        return str(db_file)

    @pytest.mark.asyncio
    async def test_returns_config_value_when_found(self, tmp_db):
        """When a lakebase config row exists in SQLite, return its value dict."""
        expected_config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
            "instance_name": "my-instance",
        }
        conn = sqlite3.connect(tmp_db)
        conn.execute(
            "INSERT INTO database_configs (key, value) VALUES (?, ?)",
            ("lakebase", json.dumps(expected_config)),
        )
        conn.commit()
        conn.close()

        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = tmp_db

        with (
            patch("src.db.database_router.os.path.exists", return_value=True),
            patch("src.config.settings.settings", mock_settings),
        ):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result == expected_config

    @pytest.mark.asyncio
    async def test_returns_none_when_no_config_row(self, tmp_db):
        """When no lakebase row exists, return None."""
        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = tmp_db

        with (
            patch("src.db.database_router.os.path.exists", return_value=True),
            patch("src.config.settings.settings", mock_settings),
        ):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_db_file_missing(self):
        """When the SQLite file does not exist, return None."""
        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = "/tmp/nonexistent_db_file.db"

        with patch("src.config.settings.settings", mock_settings):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_when_value_is_empty_string(self, tmp_db):
        """When config row value is empty string (falsy), return None."""
        conn = sqlite3.connect(tmp_db)
        conn.execute(
            "INSERT INTO database_configs (key, value) VALUES (?, ?)",
            ("lakebase", ""),
        )
        conn.commit()
        conn.close()

        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = tmp_db

        with (
            patch("src.db.database_router.os.path.exists", return_value=True),
            patch("src.config.settings.settings", mock_settings),
        ):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        """When a database error occurs (e.g., no table), return None gracefully."""
        # Create a DB file without the expected table
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
            tmp_path = f.name
        try:
            conn = sqlite3.connect(tmp_path)
            conn.close()

            mock_settings = MagicMock()
            mock_settings.SQLITE_DB_PATH = tmp_path

            with (
                patch("src.db.database_router.os.path.exists", return_value=True),
                patch("src.config.settings.settings", mock_settings),
            ):
                from src.db.database_router import get_lakebase_config_from_db

                result = await get_lakebase_config_from_db()

            assert result is None
        finally:
            os.unlink(tmp_path)

    @pytest.mark.asyncio
    async def test_relative_path_converted_to_absolute(self, tmp_path):
        """When SQLITE_DB_PATH is relative, it is converted to absolute."""
        db_file = tmp_path / "app.db"
        conn = sqlite3.connect(str(db_file))
        conn.execute("CREATE TABLE database_configs (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT INTO database_configs (key, value) VALUES (?, ?)",
            ("lakebase", json.dumps({"enabled": True})),
        )
        conn.commit()
        conn.close()

        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = None  # triggers fallback

        with (
            patch("src.db.database_router.os.path.exists", return_value=True),
            patch("src.db.database_router.os.path.isabs", return_value=False),
            patch("src.db.database_router.os.path.abspath", return_value=str(db_file)),
            patch("src.config.settings.settings", mock_settings),
        ):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result == {"enabled": True}

    @pytest.mark.asyncio
    async def test_returns_non_string_value_directly(self, tmp_db):
        """When the row value is not a string (e.g., already dict), return it directly.

        Note: SQLite stores TEXT so this tests the isinstance check branch.
        Since sqlite3 always returns strings, this tests the non-string branch
        via direct mock.
        """
        mock_settings = MagicMock()
        mock_settings.SQLITE_DB_PATH = tmp_db

        # Patch sqlite3.connect to return a cursor that returns a non-string value
        expected = {"enabled": True, "endpoint": "https://example.com"}
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = (expected,)  # value is already a dict
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        with (
            patch("src.db.database_router.os.path.exists", return_value=True),
            patch("src.config.settings.settings", mock_settings),
            patch("sqlite3.connect", return_value=mock_conn),
        ):
            from src.db.database_router import get_lakebase_config_from_db

            result = await get_lakebase_config_from_db()

        assert result == expected
        mock_conn.close.assert_called_once()


class TestGetLakebaseConfigFromDbEmptyValue:
    """Edge cases for get_lakebase_config_from_db with empty/falsy config values."""

    @pytest.mark.asyncio
    async def test_returns_none_when_value_is_null_row(self):
        """When config row value is NULL in SQLite, return None."""
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
            tmp_path = f.name
        try:
            conn = sqlite3.connect(tmp_path)
            conn.execute(
                "CREATE TABLE database_configs (key TEXT PRIMARY KEY, value TEXT)"
            )
            conn.execute(
                "INSERT INTO database_configs (key, value) VALUES (?, ?)",
                ("lakebase", None),
            )
            conn.commit()
            conn.close()

            mock_settings = MagicMock()
            mock_settings.SQLITE_DB_PATH = tmp_path

            with (
                patch("src.db.database_router.os.path.exists", return_value=True),
                patch("src.config.settings.settings", mock_settings),
            ):
                from src.db.database_router import get_lakebase_config_from_db

                result = await get_lakebase_config_from_db()

            assert result is None
        finally:
            os.unlink(tmp_path)

    @pytest.mark.asyncio
    async def test_returns_value_when_non_empty_json(self):
        """When config row has valid JSON, return the parsed dict."""
        config_value = {"enabled": False}

        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
            tmp_path = f.name
        try:
            conn = sqlite3.connect(tmp_path)
            conn.execute(
                "CREATE TABLE database_configs (key TEXT PRIMARY KEY, value TEXT)"
            )
            conn.execute(
                "INSERT INTO database_configs (key, value) VALUES (?, ?)",
                ("lakebase", json.dumps(config_value)),
            )
            conn.commit()
            conn.close()

            mock_settings = MagicMock()
            mock_settings.SQLITE_DB_PATH = tmp_path

            with (
                patch("src.db.database_router.os.path.exists", return_value=True),
                patch("src.config.settings.settings", mock_settings),
            ):
                from src.db.database_router import get_lakebase_config_from_db

                result = await get_lakebase_config_from_db()

            assert result == config_value
        finally:
            os.unlink(tmp_path)


class TestIsLakebaseEnabled:
    """Tests for is_lakebase_enabled."""

    @pytest.mark.asyncio
    async def test_returns_false_when_no_config(self):
        """When get_lakebase_config_from_db returns None, Lakebase is disabled."""
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=None,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_true_when_fully_configured(self):
        """When enabled, endpoint, and migration_completed are all truthy, return True."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_enabled_is_false(self):
        """When enabled is False, Lakebase is disabled."""
        config = {
            "enabled": False,
            "endpoint": "https://example.com",
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_endpoint_missing(self):
        """When endpoint is empty or missing, Lakebase is disabled."""
        config = {
            "enabled": True,
            "endpoint": "",
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert not result

    @pytest.mark.asyncio
    async def test_returns_false_when_endpoint_key_absent(self):
        """When endpoint key is missing from config dict, Lakebase is disabled."""
        config = {
            "enabled": True,
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert not result

    @pytest.mark.asyncio
    async def test_returns_false_when_migration_not_completed_and_no_alternatives(self):
        """When migration_completed is False and no database_type or instance_status, disabled."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "migration_completed": False,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_true_when_database_type_is_lakebase(self):
        """When migration_completed missing but database_type is 'lakebase', enabled."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "database_type": "lakebase",
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_true_when_instance_status_is_ready(self):
        """When migration_completed missing but instance_status is 'READY', enabled."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "instance_status": "READY",
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_instance_status_is_creating(self):
        """When instance_status is not READY and no migration_completed, disabled."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
            "instance_status": "CREATING",
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_on_exception(self):
        """When an exception is raised reading the config, return False."""
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            side_effect=Exception("DB table does not exist"),
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False


class TestIsLakebaseEnabledEdgeCases:
    """Additional edge cases for is_lakebase_enabled."""

    @pytest.mark.asyncio
    async def test_returns_false_when_enabled_key_missing(self):
        """When the config dict has no 'enabled' key, defaults to False."""
        config = {
            "endpoint": "https://example.com",
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_all_tertiary_keys_missing(self):
        """When migration_completed, database_type, instance_status are all absent, disabled."""
        config = {
            "enabled": True,
            "endpoint": "https://example.com",
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is False

    @pytest.mark.asyncio
    async def test_returns_true_with_all_truthy_values(self):
        """Verify the three-way AND logic with all truthy values."""
        config = {
            "enabled": True,
            "endpoint": "some-endpoint",
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_endpoint_is_none(self):
        """When endpoint is explicitly None, Lakebase is disabled."""
        config = {
            "enabled": True,
            "endpoint": None,
            "migration_completed": True,
        }
        with patch(
            "src.db.database_router.get_lakebase_config_from_db",
            new_callable=AsyncMock,
            return_value=config,
        ):
            from src.db.database_router import is_lakebase_enabled

            result = await is_lakebase_enabled()

        assert not result


class TestActivateLakebaseInSubprocess:
    """Tests for activate_lakebase_in_subprocess."""

    @pytest.mark.asyncio
    async def test_activate_lakebase_in_subprocess_disabled(self):
        """Returns False when Lakebase is not enabled."""
        with patch(
            "src.db.database_router.is_lakebase_enabled", AsyncMock(return_value=False)
        ):
            from src.db.database_router import activate_lakebase_in_subprocess

            result = await activate_lakebase_in_subprocess()
        assert result is False

    @pytest.mark.asyncio
    async def test_activate_lakebase_in_subprocess_success(self):
        """Returns True when Lakebase is enabled and activation succeeds."""
        mock_lb_factory = MagicMock()
        mock_lb_factory.create_engine = AsyncMock()
        mock_lb_factory._session_factory = MagicMock()

        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                AsyncMock(return_value=True),
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                AsyncMock(return_value={"instance_name": "test-instance"}),
            ),
            patch(
                "src.db.lakebase_session.LakebaseSessionFactory",
                return_value=mock_lb_factory,
            ) as mock_cls,
            patch("src.db.database_router.async_session_factory") as mock_asf,
            patch("src.db.lakebase_state.mark_lakebase_activated"),
        ):
            from src.db.database_router import activate_lakebase_in_subprocess

            result = await activate_lakebase_in_subprocess()

        assert result is True
        mock_cls.assert_called_once_with("test-instance")
        mock_lb_factory.create_engine.assert_awaited_once()
        mock_asf.activate_lakebase.assert_called_once_with(
            mock_lb_factory._session_factory
        )

    @pytest.mark.asyncio
    async def test_activate_lakebase_in_subprocess_error(self):
        """Returns False when an exception occurs during activation."""
        with (
            patch(
                "src.db.database_router.is_lakebase_enabled",
                AsyncMock(return_value=True),
            ),
            patch(
                "src.db.database_router.get_lakebase_config_from_db",
                AsyncMock(side_effect=Exception("boom")),
            ),
        ):
            from src.db.database_router import activate_lakebase_in_subprocess

            result = await activate_lakebase_in_subprocess()

        assert result is False


class TestModuleLevelExports:
    """Verify the module exposes the expected public functions."""

    def test_get_lakebase_config_from_db_is_callable(self):
        from src.db.database_router import get_lakebase_config_from_db

        assert callable(get_lakebase_config_from_db)

    def test_is_lakebase_enabled_is_callable(self):
        from src.db.database_router import is_lakebase_enabled

        assert callable(is_lakebase_enabled)

    def test_get_smart_db_session_is_callable(self):
        from src.db.database_router import get_smart_db_session

        assert callable(get_smart_db_session)
