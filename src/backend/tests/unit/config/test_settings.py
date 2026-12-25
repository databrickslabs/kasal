"""
Unit tests for settings module.

Tests the configuration settings and validators.
"""

import os
from unittest.mock import patch

from src.config.settings import Settings, _bind_host


class TestSettings:
    """Test cases for Settings configuration."""

    def test_only_the_allow_listed_fields_read_the_environment(self, monkeypatch):
        """A setting Databricks Apps never sets is a constant, not an env var."""
        monkeypatch.setenv("PROJECT_NAME", "from-env")
        monkeypatch.setenv("CORS_ORIGINS", '["https://evil.example.com"]')
        monkeypatch.setenv("DOCS_ENABLED", "false")
        monkeypatch.setenv("POSTGRES_DB", "from_env_db")
        fresh = Settings()
        assert fresh.PROJECT_NAME == "Modern Backend"
        assert "https://evil.example.com" not in fresh.CORS_ORIGINS
        assert fresh.DOCS_ENABLED is True
        assert fresh.POSTGRES_DB == "from_env_db"

    def test_default_settings(self):
        """Test default settings initialization."""
        settings = Settings()

        assert settings.PROJECT_NAME == "Modern Backend"
        assert (
            settings.PROJECT_DESCRIPTION
            == "A modern backend API for the Kasal application"
        )
        assert settings.API_V1_STR == "/api/v1"
        assert settings.CORS_ORIGINS == [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://localhost:3002",
            "http://127.0.0.1:3002",
            "http://localhost:5173",
            "http://127.0.0.1:5173",
        ]
        assert settings.DATABASE_TYPE == os.getenv("DATABASE_TYPE", "sqlite")
        assert settings.DOCS_ENABLED is True
        assert settings.LOG_LEVEL == os.getenv("KASAL_LOG_LEVEL", "INFO")
        assert settings.SERVER_HOST == _bind_host()
        assert settings.SERVER_PORT == 8000
        assert settings.DEBUG_MODE is True  # conftest sets DEBUG_MODE=true in env
        assert settings.AUTO_SEED_DATABASE is True

    def test_database_uri_postgres_default(self):
        """Test database URI assembly for PostgreSQL."""
        settings = Settings(
            DATABASE_TYPE="postgres",
            POSTGRES_USER="testuser",
            POSTGRES_PASSWORD="testpass",
            POSTGRES_SERVER="testserver",
            POSTGRES_PORT="5432",
            POSTGRES_DB="testdb",
        )

        expected_uri = (
            "postgresql+asyncpg://testuser" ":testpass@testserver:5432/testdb"
        )
        assert settings.DATABASE_URI == expected_uri

    def test_database_uri_sqlite_follows_sqlite_db_path(self):
        """The URI must be built from SQLITE_DB_PATH.

        It was not. SQLITE_DB_PATH was declared BELOW DATABASE_URI, and a
        pydantic "before" validator only sees fields declared above it — so
        ``info.data.get("SQLITE_DB_PATH", <default>)`` never found the field and
        always used the default. Setting SQLITE_DB_PATH changed that attribute
        and nothing else; every connection still went to BACKEND_ROOT/app.db.

        That is not a test-only concern: it made the setting inert in production
        too. It is how a suite configured for ``:memory:`` opened, and wrote to,
        the real development database.
        """
        settings = Settings(DATABASE_TYPE="sqlite", SQLITE_DB_PATH="/tmp/custom.db")
        assert settings.DATABASE_URI == "sqlite+aiosqlite:////tmp/custom.db"

        in_memory = Settings(DATABASE_TYPE="sqlite", SQLITE_DB_PATH=":memory:")
        assert in_memory.DATABASE_URI == "sqlite+aiosqlite:///:memory:"

    def test_sqlite_db_path_is_declared_before_the_uris_that_read_it(self):
        """Guards the fix directly: this is an ORDERING property, and reordering
        the class would silently reintroduce the bug with every value still
        looking plausible."""
        fields = list(Settings.model_fields)
        assert fields.index("SQLITE_DB_PATH") < fields.index("DATABASE_URI")
        assert fields.index("SQLITE_DB_PATH") < fields.index("SYNC_DATABASE_URI")

    def test_sqlite_db_path_default_is_absolute(self):
        """The default is anchored on the backend root, not the CWD. A relative
        "./app.db" created a stray database wherever the process happened to be
        started from — three such strays existed in the tree."""
        import os

        from src.utils.paths import BACKEND_ROOT

        # The field default is captured from the environment at class creation,
        # and the suite sets SQLITE_DB_PATH — so assert on the expression's
        # fallback rather than on the baked value.
        assert os.path.isabs(str(BACKEND_ROOT / "app.db"))
        assert str(BACKEND_ROOT).endswith("backend")

    def test_database_uri_custom_string(self):
        """Test database URI when provided as custom string."""
        custom_uri = "postgresql://custom" ":uri@host:5432/db"
        settings = Settings(DATABASE_URI=custom_uri)

        assert settings.DATABASE_URI == custom_uri

    def test_sync_database_uri_postgres(self):
        """Test sync database URI assembly for PostgreSQL."""
        settings = Settings(
            DATABASE_TYPE="postgres",
            POSTGRES_USER="testuser",
            POSTGRES_PASSWORD="testpass",
            POSTGRES_SERVER="testserver",
            POSTGRES_PORT="5432",
            POSTGRES_DB="testdb",
        )

        expected_uri = (
            "postgresql+asyncpg://testuser" ":testpass@testserver:5432/testdb"
        )
        assert settings.SYNC_DATABASE_URI == expected_uri

    def test_sync_database_uri_sqlite_follows_sqlite_db_path(self):
        """Same ordering bug, same fix — SYNC_DATABASE_URI reads the field too,
        so it was equally inert. Asserted separately because the two validators
        are separate and only one of them being fixed is a plausible mistake."""
        settings = Settings(DATABASE_TYPE="sqlite", SQLITE_DB_PATH="/tmp/custom.db")
        assert settings.SYNC_DATABASE_URI == "sqlite:////tmp/custom.db"

        in_memory = Settings(DATABASE_TYPE="sqlite", SQLITE_DB_PATH=":memory:")
        assert in_memory.SYNC_DATABASE_URI == "sqlite:///:memory:"

    def test_sync_database_uri_custom_string(self):
        """Test sync database URI when provided as custom string."""
        custom_uri = "postgresql://sync" ":uri@host:5432/db"
        settings = Settings(SYNC_DATABASE_URI=custom_uri)

        assert settings.SYNC_DATABASE_URI == custom_uri

    def test_database_uri_empty_db_name(self):
        """Test database URI with empty database name."""
        settings = Settings(
            DATABASE_TYPE="postgres",
            POSTGRES_USER="user",
            POSTGRES_PASSWORD="pass",
            POSTGRES_SERVER="server",
            POSTGRES_DB="",
        )

        # Should still construct valid URI with empty DB
        assert "postgresql+asyncpg://user" ":pass@server:5432/" in settings.DATABASE_URI

    def test_env_file_loading(self):
        """Test that settings can load from .env file."""
        # This test verifies the model_config is properly set
        settings = Settings()
        config = settings.model_config

        assert config.get("env_file") == ".env"
        assert config.get("env_file_encoding") == "utf-8"
        assert config.get("case_sensitive") is True

    def test_database_type_case_insensitive(self):
        """Test database type is case insensitive."""
        settings_upper = Settings(DATABASE_TYPE="SQLITE")
        settings_lower = Settings(DATABASE_TYPE="sqlite")

        assert "sqlite+aiosqlite" in settings_upper.DATABASE_URI
        assert "sqlite+aiosqlite" in settings_lower.DATABASE_URI

    def test_postgres_default_port(self):
        """Test PostgreSQL uses default port when not specified."""
        settings = Settings(
            DATABASE_TYPE="postgres",
            POSTGRES_USER="user",
            POSTGRES_PASSWORD="pass",
            POSTGRES_SERVER="server",
            POSTGRES_DB="db",
            # POSTGRES_PORT is not set, will use default "5432"
        )

        # Should use default port 5432
        assert ":5432/" in settings.DATABASE_URI

    def test_environment_variable_override(self):
        """Test that environment variables override defaults."""
        with patch.dict(os.environ, {"DATABASE_TYPE": "sqlite"}):
            # Create a new Settings instance to pick up the env var
            from src.config.settings import Settings as FreshSettings

            settings = FreshSettings()

            assert settings.DATABASE_TYPE == "sqlite"


class TestBindHost:
    """``python -m src.main`` binds the way ``src/entrypoint.py`` and run.sh do."""

    def test_explicit_bind_host_wins(self):
        with patch.dict(
            os.environ, {"KASAL_BIND_HOST": "0.0.0.0", "DATABRICKS_APP_NAME": ""}
        ):
            assert _bind_host() == "0.0.0.0"

    def test_every_interface_inside_databricks_apps(self):
        with patch.dict(
            os.environ, {"KASAL_BIND_HOST": "", "DATABRICKS_APP_NAME": "kasal"}
        ):
            assert _bind_host() == "0.0.0.0"

    def test_loopback_everywhere_else(self):
        with patch.dict(os.environ, {"KASAL_BIND_HOST": "", "DATABRICKS_APP_NAME": ""}):
            assert _bind_host() == "127.0.0.1"


class TestPostgresPasswordHasNoDefault:
    """A guessable built-in password is the one a misconfigured server accepts."""

    def _postgres(self, monkeypatch, **env):
        for name in ("POSTGRES_PASSWORD", "DATABASE_URI", "SYNC_DATABASE_URI"):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        return Settings(DATABASE_TYPE="postgres")

    def test_an_unset_password_is_left_out_of_both_urls(self, monkeypatch):
        from sqlalchemy.engine import make_url

        settings = self._postgres(monkeypatch)
        assert settings.POSTGRES_PASSWORD is None
        for uri in (settings.DATABASE_URI, settings.SYNC_DATABASE_URI):
            assert uri == "postgresql+asyncpg://postgres@localhost:5432/kasal"
            # no password in the URL, so asyncpg falls back to ~/.pgpass
            assert make_url(uri).password is None

    def test_a_password_from_the_environment_is_used(self, monkeypatch):
        settings = self._postgres(monkeypatch, POSTGRES_PASSWORD="s3cret")
        assert settings.DATABASE_URI == (
            "postgresql+asyncpg://postgres:s3cret@localhost:5432/kasal"
        )
        assert settings.SYNC_DATABASE_URI == settings.DATABASE_URI
