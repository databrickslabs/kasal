"""
Extended tests for crew_memory_service.py to push coverage to 90%+.

Covers:
- fetch_memory_backend_config (all branches)
- setup_storage_directory (all backend types, existing dir, new dir)
- create_memory_backends (databricks_config / lakebase_config dict conversion)
- configure_crew_memory_components (all backend types and branches)
- attach_memory_trace_context
- attach_tools_trace_context
- set_crew_reference_on_memory
- restore_storage_directory
"""

import importlib.util
import os
import sys
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

os.environ.setdefault("DATABASE_TYPE", "sqlite")
os.environ.setdefault("SQLITE_DB_PATH", ":memory:")

_crewai_mock = MagicMock()
# No sys.modules stubbing of kasal_engine.*: it is a real vendored package in
# this repo (the stubs date from when crewai was an absent third-party dep).
# Stubbing it shadows working code, and any src.* module imported inside the
# stub window gets cached holding MagicMocks — which breaks unrelated suites
# that share the xdist worker.
_MODULES_TO_MOCK = {
    "crewai": _crewai_mock,
    "crewai.flow": _crewai_mock.flow,
    "crewai.memory.storage": _crewai_mock.memory.storage,
    "crewai.memory.storage.rag_storage": _crewai_mock.memory.storage.rag_storage,
    "crewai.memory.storage.ltm_sqlite_storage": _crewai_mock.memory.storage.ltm_sqlite_storage,
    "crewai.project": _crewai_mock.project,
    "crewai.tasks": _crewai_mock.tasks,
    "crewai.utilities": _crewai_mock.utilities,
    "crewai.utilities.converter": _crewai_mock.utilities.converter,
    "crewai.utilities.evaluators": _crewai_mock.utilities.evaluators,
    "crewai.utilities.evaluators.task_evaluator": _crewai_mock.utilities.evaluators.task_evaluator,
    "crewai.utilities.exceptions": _crewai_mock.utilities.exceptions,
    "crewai.knowledge": _crewai_mock.knowledge,
    "crewai.llms": _crewai_mock.llms,
    "crewai.llms.providers": _crewai_mock.llms.providers,
    "crewai.llms.providers.openai": _crewai_mock.llms.providers.openai,
    "crewai.events.types": _crewai_mock.events.types,
    "asyncpg": MagicMock(),
    "chromadb": MagicMock(),
}


# Stub ONLY what is genuinely missing. `crewai` is a real dependency again — it
# is the second selectable execution engine — so stubbing it here shadows the
# installed library for anything that imports it later on the same xdist worker,
# which is the failure `services/execution/CLAUDE.md` warns about by name. The
# stubs stay for an environment where the package is absent.
def _is_installed(_name: str) -> bool:
    """Is this a real, importable package here?

    Swallows the probe's own failures: a module another file already replaced
    with a ``MagicMock`` makes ``find_spec`` raise ``ValueError: __spec__ is not
    set``, and the honest answer to "is the real package usable" is then no.
    """
    try:
        return importlib.util.find_spec(_name) is not None
    except Exception:  # noqa: BLE001
        return False


_installed = {_r for _r in {"crewai", "asyncpg", "chromadb"} if _is_installed(_r)}
_originals = {}
for _mod_name, _mock_obj in _MODULES_TO_MOCK.items():
    if _mod_name.split(".")[0] in _installed:
        continue
    _originals[_mod_name] = sys.modules.get(_mod_name)
    sys.modules[_mod_name] = _mock_obj

# Set up crewai.utilities.paths mock
_crewai_mock.utilities.paths.db_storage_path = MagicMock(
    return_value="/tmp/test_storage"
)

# Import eagerly, before any test replaces ``src.services.memory.engine`` in
# sys.modules with a MagicMock. ``configure_crew_memory_components`` imports this
# module LAZILY, and it does ``from src.services.memory.engine.memory import
# StorageBackend`` — which raises "engine is not a package" against a mock. The
# TestConfigureCrewMemoryComponents cases therefore only passed when some
# earlier test in this file had already imported it, which made the class fail
# whenever it was run on its own. Loading it here makes that explicit.
import src.services.memory.storage.adapter  # noqa: E402,F401
from src.schemas.memory_backend import (  # noqa: E402 - import follows module initialization
    MemoryBackendType,
)
from src.services.memory.run.crew_memory import (  # noqa: E402 - import follows module initialization
    CrewMemoryService,
)

for _mod_name, _original in _originals.items():
    if _original is None:
        sys.modules.pop(_mod_name, None)
    else:
        sys.modules[_mod_name] = _original


# ─────────────────────────────────────────────────────────────────────────────
# fetch_memory_backend_config
# ─────────────────────────────────────────────────────────────────────────────


class TestFetchMemoryBackendConfig:
    """Tests for fetch_memory_backend_config."""

    @pytest.mark.asyncio
    async def test_returns_none_when_no_active_config(self):
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = None

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_none_for_no_active_config_second(self):
        # Updated for app-modes: service no longer checks enable_short_term etc.
        # A None return from get_active_config means "no backend configured".
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = None  # no active backend

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_returns_config_dict_for_enabled_config(self):
        # Updated for app-modes: config dict no longer includes enable_short_term etc.
        # Only backend_type, databricks_config, and lakebase_config are included.
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_active = MagicMock()
        mock_active.backend_type.value = "databricks"
        mock_active.databricks_config = {"endpoint": "ep1"}
        mock_active.lakebase_config = None
        mock_active.cognitive_config = None
        mock_active.custom_config = None
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = mock_active

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is not None
        assert result["backend_type"] == "databricks"
        assert "databricks_config" in result

    @pytest.mark.asyncio
    async def test_returns_none_on_exception(self):
        service = CrewMemoryService({"group_id": "grp1"})

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.side_effect = Exception("DB error")
            result = await service.fetch_memory_backend_config()

        assert result is None

    @pytest.mark.asyncio
    async def test_active_config_returned_as_dict(self):
        """Active config is returned as a dict with backend_type key."""
        service = CrewMemoryService({"group_id": "grp1"})
        mock_session = AsyncMock()
        mock_active = MagicMock()
        mock_active.backend_type.value = "default"
        mock_active.databricks_config = None
        mock_active.lakebase_config = None
        mock_active.cognitive_config = None
        mock_active.custom_config = None
        mock_service = AsyncMock()
        mock_service.get_active_config.return_value = mock_active

        with patch("src.db.session.routed_scoped_session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            with patch(
                "src.services.memory.config.backend_service.MemoryBackendService",
                return_value=mock_service,
            ):
                result = await service.fetch_memory_backend_config()

        assert result is not None
        assert result["backend_type"] == "default"


# ─────────────────────────────────────────────────────────────────────────────
# setup_storage_directory
# ─────────────────────────────────────────────────────────────────────────────


class TestSetupStorageDirectory:
    """Tests for setup_storage_directory."""

    def setup_method(self):
        # Clean env
        os.environ.pop("CREWAI_STORAGE_DIR", None)

    def test_no_op_when_no_memory_backend_config(self):
        service = CrewMemoryService({})
        service.setup_storage_directory("crew_1", None)
        # Should not have set env var
        assert "CREWAI_STORAGE_DIR" not in os.environ

    def test_no_op_for_unknown_backend_type(self):
        service = CrewMemoryService({})
        service.setup_storage_directory("crew_1", {"backend_type": "other_backend"})
        assert "CREWAI_STORAGE_DIR" not in os.environ

    def _do_setup_storage(self, service, crew_id, backend_config, mock_path):
        """Helper that patches the crewai paths import properly."""
        with (
            patch("src.services.memory.run.crew_memory.Path") as MockPath,
            patch(
                "src.services.memory.run.crew_memory.db_storage_path",
                return_value="/tmp/test",
                create=True,
            ),
            patch.dict("sys.modules", {}),
        ):
            MockPath.return_value = mock_path
            service.setup_storage_directory(crew_id, backend_config)

    def test_sets_databricks_storage_dir(self):
        """Group-scoped and absolute, like every other backend.

        This used to assert ``kasal_databricks_my_crew_id`` — a bare relative
        name carrying the crew_id. Both halves were wrong: e4944393 established
        that crew_id is never part of a memory path (it is hashed from the
        agents/tasks, so it changes every chat prompt and orphans recall), and a
        relative CREWAI_STORAGE_DIR resolves against the backend source tree, so
        runs wrote store directories into the repo.
        """
        service = CrewMemoryService({"group_id": "g1"})
        with patch.dict(os.environ, {"KASAL_MEMORY_DIR": "/tmp/kasal_mem_test"}):
            service.setup_storage_directory(
                "my_crew_id", {"backend_type": "databricks"}
            )
            value = os.environ.get("CREWAI_STORAGE_DIR")

        assert value == "/tmp/kasal_mem_test/kasal_default_g1"
        assert "my_crew_id" not in value

    def test_sets_lakebase_storage_dir(self):
        """Group-scoped and absolute, like every other backend.

        This used to assert ``kasal_lakebase_my_crew_id`` — a bare relative
        name carrying the crew_id. Both halves were wrong: e4944393 established
        that crew_id is never part of a memory path (it is hashed from the
        agents/tasks, so it changes every chat prompt and orphans recall), and a
        relative CREWAI_STORAGE_DIR resolves against the backend source tree, so
        runs wrote store directories into the repo.
        """
        service = CrewMemoryService({"group_id": "g1"})
        with patch.dict(os.environ, {"KASAL_MEMORY_DIR": "/tmp/kasal_mem_test"}):
            service.setup_storage_directory("my_crew_id", {"backend_type": "lakebase"})
            value = os.environ.get("CREWAI_STORAGE_DIR")

        assert value == "/tmp/kasal_mem_test/kasal_default_g1"
        assert "my_crew_id" not in value

    def _setup_default(
        self, config, crew_id="my_crew_id", mem_root="/tmp/kasal_mem_test"
    ):
        """Run setup_storage_directory for the default backend; returns the dir.

        Pins ``KASAL_MEMORY_DIR`` so the absolute store path is deterministic.
        """
        service = CrewMemoryService(config)
        mock_path = MagicMock()
        mock_path.exists.return_value = False
        mock_path.absolute.return_value = mock_path

        with (
            patch.dict(os.environ, {"KASAL_MEMORY_DIR": mem_root}),
            patch("src.services.memory.run.crew_memory.Path") as MockPath,
        ):
            MockPath.return_value = mock_path
            with patch.dict("sys.modules", {}):
                service.setup_storage_directory(crew_id, {"backend_type": "default"})
                # Capture INSIDE the patch.dict block — it reverts os.environ
                # (including CREWAI_STORAGE_DIR) when the context exits.
                value = os.environ.get("CREWAI_STORAGE_DIR")
                assert (
                    value is not None
                ), "setup_storage_directory did not set CREWAI_STORAGE_DIR"
                return value

    def test_sets_default_storage_dir(self):
        # Empty config → group_id "default"; absolute path under the memory root.
        result = self._setup_default({})
        assert os.path.basename(result) == "kasal_default_default"
        assert result.startswith("/tmp/kasal_mem_test")

    def test_default_dir_under_known_root_not_source_tree(self):
        """The store lives under KASAL_MEMORY_DIR (deterministic), not CWD."""
        result = self._setup_default(
            {"group_id": "grp"}, mem_root="/tmp/custom_kasal_root"
        )
        assert result == "/tmp/custom_kasal_root/kasal_default_grp"

    def test_default_dir_scoped_by_group_id_not_crew_id(self):
        """LOCAL memory keys on group_id, NOT the volatile crew_id."""
        result = self._setup_default(
            {"group_id": "user_dev_localhost"}, crew_id="user_dev_localhost_crew_abc123"
        )
        assert os.path.basename(result) == "kasal_default_user_dev_localhost"
        assert "crew_abc123" not in result

    def test_default_dir_stable_across_crew_ids(self):
        """Two different crew_ids in the same group resolve to the SAME store.

        Regression guard for the bug where every chat prompt got a new crew_id
        → a fresh, empty local memory directory.
        """
        first = self._setup_default({"group_id": "grp"}, crew_id="grp_crew_aaaaaaaa")
        os.environ.pop("CREWAI_STORAGE_DIR", None)
        second = self._setup_default({"group_id": "grp"}, crew_id="grp_crew_bbbbbbbb")
        assert first == second
        assert os.path.basename(first) == "kasal_default_grp"

    def test_default_dir_same_store_for_session_scope(self):
        """Session-only mode does NOT partition the directory — session lives in
        the record scope path (root_scope), so the store stays the group store."""
        workspace = self._setup_default({"group_id": "grp"})
        os.environ.pop("CREWAI_STORAGE_DIR", None)
        session = self._setup_default(
            {
                "group_id": "grp",
                "session_id": "chat-sess-1",
                "memory_workspace_scope": False,
            }
        )
        assert workspace == session
        assert os.path.basename(session) == "kasal_default_grp"
        assert "session" not in os.path.basename(session)

    def test_default_dir_sanitizes_unsafe_chars(self):
        """Path-unsafe characters in the group id are neutralized in the dir name."""
        result = self._setup_default({"group_id": "a/b c"})
        assert os.path.basename(result) == "kasal_default_a_b_c"

    def test_root_scope_is_always_group_scoped(self):
        """root_scope is ALWAYS /<group> — session_id no longer narrows semantic
        memory (per-session recall is owned by the chat-history preamble)."""
        from src.schemas.memory_backend import MemoryBackendConfig

        cfg = MemoryBackendConfig(backend_type=MemoryBackendType.DEFAULT)
        ws = CrewMemoryService({"group_id": "grp"})._build_memory_kwargs(
            {}, None, "grp_crew_x", cfg, None
        )
        assert ws["root_scope"] == "/grp"

        # A session_id (and the legacy session-only flag) must NOT change the scope.
        ses = CrewMemoryService(
            {"group_id": "grp", "session_id": "sess1", "memory_workspace_scope": False}
        )._build_memory_kwargs({}, None, "grp_crew_x", cfg, None)
        assert ses["root_scope"] == "/grp"

    def test_saves_original_storage_dir(self):
        os.environ["CREWAI_STORAGE_DIR"] = "original_value"
        service = CrewMemoryService({})
        mock_path = MagicMock()
        mock_path.exists.return_value = False
        mock_path.absolute.return_value = mock_path

        with patch("src.services.memory.run.crew_memory.Path") as MockPath:
            MockPath.return_value = mock_path
            with patch.dict("sys.modules", {}):
                service.setup_storage_directory(
                    "crew_1", {"backend_type": "databricks"}
                )

        assert service._original_storage_dir == "original_value"

    def test_logs_existing_storage_contents(self):
        service = CrewMemoryService({})
        mock_path = MagicMock()
        mock_path.exists.return_value = True
        mock_path.absolute.return_value = mock_path
        mock_file = MagicMock()
        mock_file.name = "test.db"
        mock_file.is_dir.return_value = False
        mock_path.iterdir.return_value = [mock_file]

        with patch("src.services.memory.run.crew_memory.Path") as MockPath:
            MockPath.return_value = mock_path
            with patch.dict("sys.modules", {}):
                service.setup_storage_directory(
                    "crew_1", {"backend_type": "databricks"}
                )

    def test_handles_iterdir_exception(self):
        service = CrewMemoryService({})
        mock_path = MagicMock()
        mock_path.exists.return_value = True
        mock_path.absolute.return_value = mock_path
        mock_path.iterdir.side_effect = PermissionError("no access")

        with patch("src.services.memory.run.crew_memory.Path") as MockPath:
            MockPath.return_value = mock_path
            with patch.dict("sys.modules", {}):
                service.setup_storage_directory(
                    "crew_1", {"backend_type": "databricks"}
                )


# ─────────────────────────────────────────────────────────────────────────────
# create_memory_backends
# ─────────────────────────────────────────────────────────────────────────────


class TestCreateMemoryBackends:
    """Tests for create_memory_backends."""

    @pytest.mark.asyncio
    async def test_converts_databricks_config_dict_to_object(self):
        # Updated for app-modes: use memory_index instead of short_term/long_term/entity_index
        service = CrewMemoryService({"execution_id": "job_1"})
        memory_backend_config = {
            "backend_type": "databricks",
            "databricks_config": {
                "endpoint_name": "ep",
                "memory_index": "cat.sch.unified",
            },
        }

        with patch(
            "src.services.memory.run.crew_memory.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ) as mock_factory:
            result = await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        assert "unified" in result

    @pytest.mark.asyncio
    async def test_converts_lakebase_config_dict_to_object(self):
        # Updated for app-modes: use memory_table instead of old per-type tables
        service = CrewMemoryService({"execution_id": "job_1"})
        memory_backend_config = {
            "backend_type": "lakebase",
            "lakebase_config": {
                "memory_table": "crew_memory",
            },
        }

        with patch(
            "src.services.memory.run.crew_memory.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=MagicMock(),
        ) as mock_factory:
            result = await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        assert "unified" in result

    @pytest.mark.asyncio
    async def test_passes_job_id_to_factory(self):
        # Updated for app-modes: create_memory_backends delegates to create_unified_storage
        # which uses execution_id from self.config as job_id
        service = CrewMemoryService({"execution_id": "my_job_id"})
        memory_backend_config = {
            "backend_type": "default",
        }

        with patch(
            "src.services.memory.run.crew_memory.MemoryBackendFactory.create_unified_storage",
            new_callable=AsyncMock,
            return_value=None,  # DEFAULT backend returns None
        ) as mock_factory:
            await service.create_memory_backends(
                memory_backend_config=memory_backend_config,
                crew_id="crew_1",
                embedder=None,
            )

        assert mock_factory.called
        call_kwargs = mock_factory.call_args[1]
        assert call_kwargs.get("job_id") == "my_job_id"


class TestConfigureCrewMemoryComponents:
    """Tests for configure_crew_memory_components.

    Updated for app-modes: the method now takes a single ``storage`` arg
    (a StorageBackend or None) instead of the old ``memory_backends`` dict.
    """

    def _make_memory_config(self, backend_type_str):
        """Create a MemoryBackendConfig-like MagicMock for the given type."""

        cfg = MagicMock()
        cfg.backend_type = MemoryBackendType(backend_type_str)
        cfg.cognitive_config = None
        return cfg

    def _crewai_memory_mocks(self):
        """Return a dict of crewai module mocks."""
        mock_crewai_mem = MagicMock()
        mock_memory_instance = MagicMock()
        mock_crewai_mem.Memory = MagicMock(return_value=mock_memory_instance)
        return {
            "src.services.memory.engine": mock_crewai_mem,
        }

    def test_disables_memory_when_default_no_embedder(self):
        # DEFAULT backend with no embedder and no OPENAI_API_KEY → memory=False
        import os

        os.environ.pop("OPENAI_API_KEY", None)
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("default")

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs,
                memory_config,
                storage=None,
                crew_id="crew_1",
                custom_embedder=None,
            )

        assert result.get("memory") is False

    def test_configures_default_backend_with_custom_embedder(self):
        # With a custom embedder, Memory is created with the embedder
        service = CrewMemoryService({"execution_id": "job_1"})
        crew_kwargs = {}
        memory_config = self._make_memory_config("default")
        custom_embedder = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs,
                memory_config,
                storage=None,
                crew_id="crew_1",
                custom_embedder=custom_embedder,
            )

        # Memory should be set (not False) since we have an embedder
        assert "memory" in result

    def test_configures_lakebase_with_storage(self):
        # LAKEBASE backend with a storage backend provided → Memory is built with storage
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("lakebase")
        mock_storage = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )

        assert "memory" in result

    def test_configures_databricks_with_storage(self):
        # DATABRICKS backend with storage provided → Memory is built with storage
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("databricks")
        mock_storage = MagicMock()

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )

        assert "memory" in result

    def test_handles_import_error_gracefully(self):
        service = CrewMemoryService({})
        crew_kwargs = {"memory": True}
        memory_config = self._make_memory_config("databricks")

        # Simulate ImportError by setting crewai.memory to None
        with patch.dict("sys.modules", {"src.services.memory.engine": None}):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=MagicMock(), crew_id="crew_1"
            )
        # Should return crew_kwargs after error (memory=False)
        assert result is not None

    def test_handles_memory_construction_exception(self):
        service = CrewMemoryService({})
        crew_kwargs = {}
        memory_config = self._make_memory_config("databricks")
        mock_storage = MagicMock()

        mocks = self._crewai_memory_mocks()
        mocks["src.services.memory.engine"].Memory.side_effect = RuntimeError(
            "Memory build failed"
        )
        with patch.dict("sys.modules", mocks):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=mock_storage, crew_id="crew_1"
            )
        # Should fall back to memory=False on exception
        assert result.get("memory") is False

    def test_no_storage_with_embedder_creates_memory(self):
        """Non-DEFAULT backend with no storage but embedder in crew_kwargs."""
        service = CrewMemoryService({})
        crew_kwargs = {"embedder": MagicMock()}

        from src.schemas.memory_backend import MemoryBackendType as MBT

        memory_config = self._make_memory_config("databricks")
        memory_config.backend_type = MBT.DATABRICKS

        with patch.dict("sys.modules", self._crewai_memory_mocks()):
            result = service.configure_crew_memory_components(
                crew_kwargs, memory_config, storage=None, crew_id="crew_1"
            )

        assert result is not None


# ─────────────────────────────────────────────────────────────────────────────
# attach_memory_trace_context
# ─────────────────────────────────────────────────────────────────────────────


class TestAttachMemoryTraceContext:
    """Tests for attach_memory_trace_context."""

    def test_attaches_trace_to_short_term_memory(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_storage = MagicMock()
        mock_storage.trace_context = None
        mock_mem = MagicMock()
        mock_mem.storage = mock_storage
        mock_mem.trace_context = None
        mock_crew._short_term_memory = mock_mem
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        service.attach_memory_trace_context(
            mock_crew, {"backend_type": "databricks"}, {}
        )

        # trace_context should have been set on storage
        assert hasattr(mock_storage, "trace_context")

    def test_handles_none_crew_attributes(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()
        mock_crew._short_term_memory = None
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        # Should not raise
        service.attach_memory_trace_context(mock_crew, None, {})

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        # Pass something that will throw when accessing attributes
        broken_crew = MagicMock()
        broken_crew._short_term_memory.storage.trace_context.__set__ = MagicMock(
            side_effect=Exception("fail")
        )

        # Should not raise
        service.attach_memory_trace_context(broken_crew, {}, {})

    def test_sets_trace_context_with_run_name_fallback(self):
        service = CrewMemoryService({"run_name": "run_abc", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_storage = MagicMock()
        mock_storage.trace_context = None
        mock_mem = MagicMock()
        mock_mem.storage = mock_storage
        mock_crew._short_term_memory = mock_mem
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None

        service.attach_memory_trace_context(mock_crew, {}, {})
        # Storage should have trace_context set


# ─────────────────────────────────────────────────────────────────────────────
# attach_tools_trace_context
# ─────────────────────────────────────────────────────────────────────────────


class TestAttachToolsTraceContext:
    """Tests for attach_tools_trace_context."""

    def test_attaches_trace_to_agent_tools(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()

        # Use a real object with __dict__ so setattr works
        class MockTool:
            name = "test_tool"

        mock_tool = MockTool()
        mock_agent = MagicMock()
        mock_agent.tools = [mock_tool]
        mock_agent.role = "Researcher"
        mock_crew.agents = [mock_agent]
        mock_crew.tasks = []

        service.attach_tools_trace_context(mock_crew, {})

        # trace_context should have been set on tool
        assert hasattr(mock_tool, "trace_context")

    def test_attaches_trace_to_task_tools(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})
        mock_crew = MagicMock()
        mock_crew.agents = []

        class MockTool:
            name = "task_tool"

        mock_tool = MockTool()
        mock_task = MagicMock()
        mock_task.tools = [mock_tool]
        mock_task.description = "Test task"
        mock_crew.tasks = [mock_task]

        service.attach_tools_trace_context(mock_crew, {})

        assert hasattr(mock_tool, "trace_context")

    def test_handles_no_agents_or_tasks(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()
        mock_crew.agents = []
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        # Crew without agents/tasks attribute - will raise AttributeError internally
        broken_crew = "not a crew"

        # Should not raise
        service.attach_tools_trace_context(broken_crew, {})

    def test_uses_inputs_run_name_fallback(self):
        service = CrewMemoryService({"inputs": {"run_name": "run_from_inputs"}})
        mock_crew = MagicMock()
        mock_crew.agents = []
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})

    def test_tool_without_dict_is_skipped_gracefully(self):
        service = CrewMemoryService({"execution_id": "job_1"})
        mock_crew = MagicMock()

        # A tool without __dict__ (e.g., a built-in function)
        class NoDict:
            __slots__ = ()

        mock_agent = MagicMock()
        mock_agent.tools = [NoDict()]
        mock_agent.role = "Dev"
        mock_crew.agents = [mock_agent]
        mock_crew.tasks = []

        # Should not raise
        service.attach_tools_trace_context(mock_crew, {})


class TestAttachToolsTraceContextValues:
    """What the attached context says, and that one refusing tool skips only itself."""

    def test_every_tool_gets_the_runs_context(self):
        service = CrewMemoryService({"execution_id": "job_1", "group_id": "grp"})

        class Tool:
            pass

        agent_tool, task_tool = Tool(), Tool()
        crew = MagicMock()
        crew.agents = [MagicMock(tools=[agent_tool], role="R"), MagicMock(tools=[])]
        crew.tasks = [MagicMock(tools=[task_tool], description="T")]

        service.attach_tools_trace_context(crew, {})

        expected = {
            "job_id": "job_1",
            "group_context": {"primary_group_id": "grp"},
            "execution_id": "job_1",
        }
        assert agent_tool.trace_context == expected
        assert task_tool.trace_context == expected

    def test_a_tool_refusing_the_attribute_does_not_stop_the_rest(self):
        service = CrewMemoryService({"run_name": "run_9"})

        class Refuses:
            def __setattr__(self, name, value):
                raise ValueError("no extra fields")

        class Tool:
            pass

        ok = Tool()
        crew = MagicMock()
        crew.agents = [MagicMock(tools=[Refuses(), ok], role="R")]
        crew.tasks = []

        service.attach_tools_trace_context(crew, {})

        assert ok.trace_context["job_id"] == "run_9"
        assert ok.trace_context["group_context"] == {"primary_group_id": "default"}


# NOTE: attach_execution_trace_context moved to the shared common package; its
# tests live in tests/unit/engines/kasal/common/test_trace_context.py.


# ─────────────────────────────────────────────────────────────────────────────
# set_crew_reference_on_memory
# ─────────────────────────────────────────────────────────────────────────────


class TestSetCrewReferenceOnMemory:
    """Tests for set_crew_reference_on_memory.

    Updated for app-modes: the method now uses crew._memory (unified Memory)
    instead of crew._short_term_memory/_long_term_memory/_entity_memory.
    """

    def test_sets_crew_on_unified_storage(self):
        # New API: set_crew_reference_on_memory uses crew._memory._storage
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_storage = MagicMock(spec=["crew"])
        mock_storage.crew = None
        mock_memory = MagicMock()
        mock_memory._storage = mock_storage
        mock_crew._memory = mock_memory
        mock_crew.agents = []

        service.set_crew_reference_on_memory(mock_crew)

        assert mock_storage.crew == mock_crew

    def test_sets_agent_context_on_unified_storage(self):
        # Agent context is set when storage has set_agent_context
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_storage = MagicMock(spec=["set_agent_context"])
        mock_agent = MagicMock()
        mock_agent.role = "Dev"
        mock_crew.agents = [mock_agent]
        mock_memory = MagicMock()
        mock_memory._storage = mock_storage
        mock_crew._memory = mock_memory

        service.set_crew_reference_on_memory(mock_crew)

        mock_storage.set_agent_context.assert_called_once_with(mock_agent)

    def test_does_nothing_when_no_memory(self):
        # When _memory is None/falsy, nothing is done
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_crew._memory = None

        # Should not raise
        service.set_crew_reference_on_memory(mock_crew)

    def test_handles_exception_gracefully(self):
        service = CrewMemoryService({})
        broken_crew = "not a crew"

        # Should not raise
        service.set_crew_reference_on_memory(broken_crew)

    def test_handles_missing_memory_attributes(self):
        service = CrewMemoryService({})
        mock_crew = MagicMock()
        mock_crew._long_term_memory = None
        mock_crew._entity_memory = None
        mock_crew._short_term_memory = None

        # Should not raise
        service.set_crew_reference_on_memory(mock_crew)


# ─────────────────────────────────────────────────────────────────────────────
# restore_storage_directory
# ─────────────────────────────────────────────────────────────────────────────


class TestMemoryLlmOverride:
    """``memory_llm_model`` must resolve to a CONFIGURED LLM instance, never a
    bare model string — a bare string makes CrewAI build an unconfigured OpenAI
    LLM and 401 on the placeholder key (regression for the memory-LLM override)."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("has_tuning", [True, False])
    async def test_resolve_uses_default_without_override(self, has_tuning):
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = (
            MagicMock(memory_llm_model=None) if has_tuning else None
        )
        fake_llm = MagicMock(name="DefaultLLM")
        with (
            patch("src.utils.model_config.DEFAULT_ENGINE_MODEL", "configured-default"),
            patch(
                "src.services.llm.manager.LLMManager.configure_kasal_llm",
                new=AsyncMock(return_value=fake_llm),
            ) as configure,
        ):
            result = await service.resolve_memory_llm_override(mem_cfg)
        configure.assert_awaited_once_with("configured-default", "grp1")
        assert result is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_uses_session_model_without_override(self):
        from src.schemas.memory_backend import MemoryBackendConfig, MemoryBackendType

        service = CrewMemoryService({"group_id": "grp1", "model": "session-model"})
        mem_cfg = MemoryBackendConfig(backend_type=MemoryBackendType.DEFAULT)
        fake_llm = MagicMock(name="SessionLLM")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(return_value=fake_llm),
        ) as configure:
            result = await service.resolve_memory_llm_override(mem_cfg)
        configure.assert_awaited_once_with("session-model", "grp1")
        kwargs = service._build_memory_kwargs(
            crew_kwargs={"agents": []},
            custom_embedder=None,
            crew_id="session",
            memory_config=mem_cfg,
            memory_llm_override=result,
        )
        assert kwargs["llm"] is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_builds_configured_instance_for_override(self):
        service = CrewMemoryService({"group_id": "grp1", "model": "session-model"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = MagicMock(
            memory_llm_model="databricks-claude-haiku-4-5"
        )
        fake_llm = MagicMock(name="ConfiguredLLM")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(return_value=fake_llm),
        ) as mock_cfg:
            result = await service.resolve_memory_llm_override(mem_cfg)
        mock_cfg.assert_awaited_once_with("databricks-claude-haiku-4-5", "grp1")
        assert result is fake_llm

    @pytest.mark.asyncio
    async def test_resolve_falls_back_to_none_on_error(self):
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        mem_cfg.cognitive_config = MagicMock(memory_llm_model="databricks-bad")
        with patch(
            "src.services.llm.manager.LLMManager.configure_kasal_llm",
            new=AsyncMock(side_effect=RuntimeError("model not found")),
        ):
            assert await service.resolve_memory_llm_override(mem_cfg) is None

    def test_build_kwargs_uses_override_instance_not_bare_string(self):
        """The fix: the configured instance is used as Memory's llm, and the bare
        model key never leaks into the Memory kwargs."""
        service = CrewMemoryService({"group_id": "grp1"})
        mem_cfg = MagicMock()
        cog = MagicMock()
        cog.model_dump.return_value = {
            "memory_llm_model": "databricks-claude-haiku-4-5",
            "exploration_budget": 0,
        }
        mem_cfg.cognitive_config = cog
        configured = MagicMock(name="ConfiguredLLM")

        kwargs = service._build_memory_kwargs(
            crew_kwargs={"agents": []},
            custom_embedder=None,
            crew_id="c",
            memory_config=mem_cfg,
            memory_llm_override=configured,
        )

        assert kwargs["llm"] is configured  # configured instance, not the string
        assert "memory_llm_model" not in kwargs  # bare key never passed to Memory
        assert kwargs.get("exploration_budget") == 0  # other cognitive knobs still map
