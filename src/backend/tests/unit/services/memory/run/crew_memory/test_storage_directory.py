"""CrewMemoryService choosing and preparing the memory storage directory."""

import os
from unittest.mock import MagicMock, patch

from src.schemas.memory_backend import MemoryBackendType
from src.services.memory.run.crew_memory import CrewMemoryService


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
