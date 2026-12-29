import logging
import os
from typing import Any, ClassVar, List, Mapping, Optional, Tuple, Type

from pydantic import ValidationInfo, field_validator, model_validator
from pydantic.fields import FieldInfo
from pydantic_settings import (
    BaseSettings,
    DotEnvSettingsSource,
    EnvSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from src.utils.paths import BACKEND_ROOT

#: The ONLY fields the environment (or a local .env file) may set. Every one is
#: set by the Databricks Apps launcher (``entrypoint.py``), by Kasal itself for a
#: child process, or by local development (``run.sh`` / ``./run.sh postgres``).
#: Every other field is a constant: a setting nobody sets in Databricks Apps is
#: a setting that is never set — it belongs in Configuration or in the code.
ENV_FIELDS = frozenset(
    {
        "DATABASE_TYPE",
        "DATABASE_URI",
        "SYNC_DATABASE_URI",
        "SQLITE_DB_PATH",
        "POSTGRES_SERVER",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
        "POSTGRES_PORT",
        # Development switches; forced off inside Databricks Apps (see below).
        "DEBUG_MODE",
        "KASAL_EVENT_TRIGGERS_ALLOW_PRIVATE_WEBHOOKS",
        # Set by the server for the run subprocesses it starts.
        "KASAL_BOOT_ID",
        # Set by the headless SDK for a local run signed in with a CLI profile.
        "KASAL_LOCAL_PROFILE",
    }
)


def _postgres_uri(fields: Mapping[str, object]) -> str:
    """The asyncpg URL built from the ``POSTGRES_*`` fields.

    The password is part of the URL only when one is configured. Without one,
    asyncpg reads ``~/.pgpass`` (the libpq convention), and a server that trusts
    local connections needs none. ``PGPASSWORD`` works in this process only: the
    crew and flow subprocesses drop credential-named variables except
    ``POSTGRES_PASSWORD`` (``utils/databricks_app.CHILD_ENV_CREDENTIALS``). There
    is no built-in password: a guessable default is the one a misconfigured
    server accepts.
    """
    user = fields.get("POSTGRES_USER")
    password = fields.get("POSTGRES_PASSWORD")
    login = f"{user}:{password}" if password else f"{user}"
    host = fields.get("POSTGRES_SERVER")
    port = fields.get("POSTGRES_PORT", 5432)
    return (
        f"postgresql+asyncpg://{login}@{host}:{port}/{fields.get('POSTGRES_DB') or ''}"
    )


class _OnlyEnvFields:
    """Mixin for a settings source: ignore every field not in ENV_FIELDS."""

    def get_field_value(
        self, field: FieldInfo, field_name: str
    ) -> Tuple[Any, str, bool]:
        if field_name not in ENV_FIELDS:
            return None, field_name, False
        value: Tuple[Any, str, bool] = super().get_field_value(  # type: ignore[misc]
            field, field_name
        )
        return value


class _EnvSource(_OnlyEnvFields, EnvSettingsSource):
    pass


class _DotEnvSource(_OnlyEnvFields, DotEnvSettingsSource):
    pass


def _bind_host() -> str:
    """``KASAL_BIND_HOST``; else every interface inside Databricks Apps (the
    platform proxy must reach the app), else loopback. The same rule as
    ``src/entrypoint.py`` and ``run.sh``."""
    explicit = os.getenv("KASAL_BIND_HOST", "").strip()
    if explicit:
        return explicit
    return "0.0.0.0" if os.getenv("DATABRICKS_APP_NAME") else "127.0.0.1"


class Settings(BaseSettings):
    PROJECT_NAME: ClassVar[str] = "Modern Backend"
    PROJECT_DESCRIPTION: ClassVar[str] = (
        "A modern backend API for the Kasal application"
    )
    # The release number, plain X.Y.Z (the Databricks SDK's User-Agent rejects
    # anything else). Bump it with both pyproject.toml files and the frontend
    # package.json; tests/unit/config/test_version.py checks that they agree.
    VERSION: ClassVar[str] = "2.0.0"
    API_V1_STR: ClassVar[str] = "/api/v1"

    # The localhost dev-server origins are the default OUTSIDE Databricks Apps
    # only (see _apply_databricks_apps_policy): there the SPA is served from the
    # app's own origin, and a credentialed CORS allowance for localhost is
    # something any page on the viewer's machine could use.
    CORS_ORIGINS: List[str] = [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:3002",
        "http://127.0.0.1:3002",
        "http://localhost:5173",
        "http://127.0.0.1:5173",
    ]

    # Database settings
    #
    # 'sqlite' or 'postgres'. The default is SQLite, the same as ``run.sh`` and
    # the Databricks Apps entrypoint. It used to be "postgres" here while run.sh
    # defaulted to SQLite, so the documented companion commands that do not go
    # through run.sh (``alembic upgrade head``, ``python run_seeders.py``) hit
    # postgres@localhost while the server used app.db. Every entry point must
    # agree; opt in to PostgreSQL with DATABASE_TYPE=postgres.
    DATABASE_TYPE: str = os.getenv("DATABASE_TYPE", "sqlite")
    POSTGRES_SERVER: str = "localhost"
    POSTGRES_USER: str = "postgres"
    # No default: set it in the environment, or leave it unset and let asyncpg
    # read ~/.pgpass (see ``_postgres_uri``).
    POSTGRES_PASSWORD: Optional[str] = None
    POSTGRES_DB: str = "kasal"
    POSTGRES_PORT: str = "5432"

    # Per-crew kickoff timeout inside a flow run (seconds). Large Power BI models
    # with LLM DAX translation + reconciliation cycles legitimately run long.
    KASAL_FLOW_CREW_TIMEOUT_SECONDS: float = 2400.0

    # Whole-run wall clock for a crew or flow run (seconds), counted from when
    # its process starts. A run may carry its own value (``run_timeout_seconds``,
    # capped at ``src/schemas/run_timeout.py``); this default applies otherwise.
    KASAL_CREW_RUN_TIMEOUT_SECONDS: float = 3600.0

    # Database file path for SQLite.
    #
    # The default is ABSOLUTE on purpose. It used to be "./app.db", which
    # resolves against the process CWD — so a script run from the repo root or
    # from src/frontend/ silently created its own empty database there instead
    # of opening the real one. Three such strays existed in the tree.
    #
    # DECLARED BEFORE DATABASE_URI, and that ordering is load-bearing. A pydantic
    # "before" validator only sees fields declared ABOVE it, via ``info.data``.
    # While this sat below, ``assemble_db_connection``'s
    # ``info.data.get("SQLITE_DB_PATH", <default>)`` never found the field and
    # silently used the default — so SQLITE_DB_PATH was inert: setting it in the
    # environment changed this attribute and nothing else, and every connection
    # still went to BACKEND_ROOT/app.db. That is how a test suite configured for
    # ``:memory:`` opened, and wrote to, the real development database.
    SQLITE_DB_PATH: Optional[str] = os.getenv(
        "SQLITE_DB_PATH", str(BACKEND_ROOT / "app.db")
    )

    DATABASE_URI: Optional[str] = None
    SYNC_DATABASE_URI: Optional[str] = None

    @field_validator("DATABASE_URI", mode="before")
    def assemble_db_connection(cls, v: Optional[str], info: ValidationInfo) -> Any:
        if isinstance(v, str):
            return v

        # Check database type to determine URI format
        db_type = info.data.get("DATABASE_TYPE", "sqlite")

        if db_type.lower() == "sqlite":
            sqlite_path = info.data.get("SQLITE_DB_PATH", str(BACKEND_ROOT / "app.db"))
            return f"sqlite+aiosqlite:///{sqlite_path}"
        else:
            # PostgreSQL - return string instead of PostgresDsn to avoid validation issues
            return _postgres_uri(info.data)

    @field_validator("SYNC_DATABASE_URI", mode="before")
    def assemble_sync_db_connection(cls, v: Optional[str], info: ValidationInfo) -> Any:
        if isinstance(v, str):
            return v

        # Check database type to determine URI format
        db_type = info.data.get("DATABASE_TYPE", "sqlite")

        if db_type.lower() == "sqlite":
            sqlite_path = info.data.get("SQLITE_DB_PATH", str(BACKEND_ROOT / "app.db"))
            return f"sqlite:///{sqlite_path}"
        else:
            # Use asyncpg for sync operations too - avoid psycopg2 dependency
            return _postgres_uri(info.data)

    # API Documentation
    DOCS_ENABLED: bool = True

    # Logging (KASAL_LOG_LEVEL is set by app.yaml and run.sh).
    LOG_LEVEL: str = os.getenv("KASAL_LOG_LEVEL", "INFO")

    # Server settings (``python -m src.main`` only; run.sh and Apps run uvicorn).
    SERVER_HOST: ClassVar[str] = _bind_host()
    SERVER_PORT: ClassVar[int] = 8000
    DEBUG_MODE: bool = False

    # Local development fallback user: the identity a request WITHOUT an
    # identity header runs as, when LOCAL_DEV_AUTH=true (run.sh sets it; see
    # core/local_dev_auth.local_dev_auth_enabled). Ignored in Databricks Apps and
    # with ENVIRONMENT=production, where the platform proxy provides
    # X-Forwarded-Email. The dev frontend always sends its own header
    # (VITE_DEV_USER_EMAIL), which wins over this.
    LOCAL_DEV_USER_EMAIL: ClassVar[str] = "dev@localhost"

    # Seed the database at startup (the seeders are idempotent).
    AUTO_SEED_DATABASE: ClassVar[bool] = True

    # Deliver trigger webhooks to loopback/private addresses (skips the SSRF
    # check). A local-dev convenience for a localhost receiver; refused inside
    # Databricks Apps.
    KASAL_EVENT_TRIGGERS_ALLOW_PRIVATE_WEBHOOKS: bool = False

    # Local development only: the Databricks CLI profile this process signs in
    # with, asked for a fresh token on every use (utils/local_profile_auth). Set
    # by the headless SDK; empty means no profile. Never set in Databricks Apps.
    KASAL_LOCAL_PROFILE: str = ""

    # Which server process started this run subprocess, so the approval gates
    # it raises name their owner (services/hitl/boot.py). Empty in the server.
    KASAL_BOOT_ID: str = ""

    @model_validator(mode="after")
    def _apply_databricks_apps_policy(self) -> "Settings":
        """Inside Databricks Apps, development-only flags do nothing.

        ``DEBUG_MODE`` (cross-workspace debug endpoints),
        ``KASAL_EVENT_TRIGGERS_ALLOW_PRIVATE_WEBHOOKS`` (disables the webhook
        SSRF check) and ``DOCS_ENABLED`` (serves the OpenAPI schema) are forced
        off, with an error logged when one was set; ``CORS_ORIGINS`` keeps its
        localhost default only outside Apps. Hosting is DERIVED from the
        platform's own variables, never from ``ENVIRONMENT``.
        """
        from src.utils.databricks_app import on_databricks_apps

        if not on_databricks_apps():
            return self
        log = logging.getLogger(__name__)
        for flag in (
            "DEBUG_MODE",
            "KASAL_EVENT_TRIGGERS_ALLOW_PRIVATE_WEBHOOKS",
            "DOCS_ENABLED",
        ):
            if flag in self.model_fields_set and getattr(self, flag):
                log.error(
                    "%s is set but ignored inside Databricks Apps (unsafe there)",
                    flag,
                )
            setattr(self, flag, False)
        if "CORS_ORIGINS" not in self.model_fields_set:
            self.CORS_ORIGINS = []
        if os.getenv("ENVIRONMENT", "").strip().lower() not in (
            "",
            "production",
            "prod",
        ):
            log.warning(
                "ENVIRONMENT=%s is ignored: inside Databricks Apps Kasal always "
                "runs as production",
                os.getenv("ENVIRONMENT"),
            )
        return self

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: Type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> Tuple[PydanticBaseSettingsSource, ...]:
        """Constructor arguments, then ENV_FIELDS from the environment / .env."""
        return (
            init_settings,
            _EnvSource(settings_cls),
            _DotEnvSource(settings_cls),
        )


settings = Settings()
