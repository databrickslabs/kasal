"""CrewGenerationService tool handling: tool details, name-to-id maps, and the persistent-memory check."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from .support import build_service


class TestHasPersistentMemoryBackend:
    def setup_method(self):
        self.service, self.session, *_ = build_service()

    def _patch_repo(self, get_by_type):
        """Patch MemoryBackendRepository (lazily imported) and return the patcher.

        get_by_type is installed as an AsyncMock (return_value or side_effect).
        """
        mock_repo = Mock()
        mock_repo.get_by_type = get_by_type
        mock_repo_cls = Mock(return_value=mock_repo)
        return (
            patch(
                "src.repositories.memory_backend_repository.MemoryBackendRepository",
                mock_repo_cls,
            ),
            mock_repo,
        )

    @pytest.mark.asyncio
    async def test_returns_true_when_databricks_backend_exists(self):
        gc = Mock()
        gc.primary_group_id = "grp1"
        # First call (DATABRICKS) returns a backend -> True, never checks LAKEBASE
        patcher, mock_repo = self._patch_repo(AsyncMock(return_value=[Mock()]))
        with patcher:
            result = await self.service._has_persistent_memory_backend(self.session, gc)
        assert result is True

    @pytest.mark.asyncio
    async def test_returns_true_when_lakebase_backend_exists(self):
        gc = Mock()
        gc.primary_group_id = "grp1"
        # DATABRICKS -> empty, LAKEBASE -> backend present
        patcher, mock_repo = self._patch_repo(AsyncMock(side_effect=[[], [Mock()]]))
        with patcher:
            result = await self.service._has_persistent_memory_backend(self.session, gc)
        assert result is True
        assert mock_repo.get_by_type.await_count == 2

    @pytest.mark.asyncio
    async def test_returns_false_when_no_backend(self):
        gc = Mock()
        gc.primary_group_id = "grp1"
        patcher, mock_repo = self._patch_repo(AsyncMock(return_value=[]))
        with patcher:
            result = await self.service._has_persistent_memory_backend(self.session, gc)
        assert result is False
        # Both DATABRICKS and LAKEBASE checked
        assert mock_repo.get_by_type.await_count == 2

    @pytest.mark.asyncio
    async def test_returns_false_when_group_context_none(self):
        # group_context is None -> short-circuits to False, repo never instantiated
        result = await self.service._has_persistent_memory_backend(self.session, None)
        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_primary_group_id_missing(self):
        gc = Mock()
        gc.primary_group_id = None
        result = await self.service._has_persistent_memory_backend(self.session, gc)
        assert result is False

    @pytest.mark.asyncio
    async def test_returns_false_when_repo_raises(self):
        gc = Mock()
        gc.primary_group_id = "grp1"
        patcher, mock_repo = self._patch_repo(
            AsyncMock(side_effect=RuntimeError("db down"))
        )
        with patcher:
            result = await self.service._has_persistent_memory_backend(self.session, gc)
        assert result is False


class TestSafeGetAttr:
    def setup_method(self):
        self.service, *_ = build_service()

    def test_dict_existing(self):
        assert self.service._safe_get_attr({"k": "v"}, "k") == "v"

    def test_dict_missing_default(self):
        assert self.service._safe_get_attr({"k": "v"}, "other", "d") == "d"

    def test_dict_missing_no_default(self):
        assert self.service._safe_get_attr({"k": "v"}, "other") is None

    def test_object_existing(self):
        class OutputStub:
            x = 5

        assert self.service._safe_get_attr(OutputStub(), "x") == 5

    def test_object_missing_default(self):
        class OutputStub:
            pass

        assert self.service._safe_get_attr(OutputStub(), "y", "d") == "d"

    def test_object_missing_no_default(self):
        class OutputStub:
            pass

        assert self.service._safe_get_attr(OutputStub(), "y") is None

    def test_none_object(self):
        assert self.service._safe_get_attr(None, "x") is None

    def test_none_object_with_default(self):
        assert self.service._safe_get_attr(None, "x", "d") == "d"


class TestCreateToolNameToIdMap:
    def setup_method(self):
        self.service, *_ = build_service()

    def test_basic_mapping(self):
        tools = [{"name": "A", "id": "1"}, {"name": "B", "id": "2"}]
        result = self.service._create_tool_name_to_id_map(tools)
        assert result == {"A": "1", "B": "2"}

    def test_empty(self):
        assert self.service._create_tool_name_to_id_map([]) == {}

    def test_missing_name(self):
        tools = [{"id": "1"}]
        assert self.service._create_tool_name_to_id_map(tools) == {}

    def test_missing_id(self):
        tools = [{"name": "A"}]
        assert self.service._create_tool_name_to_id_map(tools) == {}

    def test_title_takes_precedence(self):
        tools = [{"title": "TitleName", "name": "RegName", "id": "1"}]
        result = self.service._create_tool_name_to_id_map(tools)
        assert result["TitleName"] == "1"
        assert result["RegName"] == "1"

    def test_title_same_as_name(self):
        tools = [{"title": "Same", "name": "Same", "id": "1"}]
        result = self.service._create_tool_name_to_id_map(tools)
        assert result == {"Same": "1"}

    def test_numeric_id_converted_to_string(self):
        tools = [{"name": "A", "id": 42}]
        result = self.service._create_tool_name_to_id_map(tools)
        assert result["A"] == "42"


class TestGetToolDetails:
    def setup_method(self):
        self.service, *_ = build_service()

    def _make_tool_obj(self, title="T", id_val="1", has_model_dump=True):
        tool = Mock()
        tool.title = title
        tool.id = id_val
        if has_model_dump:
            tool.model_dump = Mock(
                return_value={
                    "name": title,
                    "description": f"desc-{title}",
                    "id": id_val,
                }
            )
        else:
            # Remove model_dump so hasattr returns False
            del tool.model_dump
        return tool

    def _make_tool_service(self, tools):
        ts = Mock()
        resp = Mock()
        resp.tools = tools
        ts.get_all_tools = AsyncMock(return_value=resp)
        return ts

    @pytest.mark.asyncio
    async def test_string_identifier_found_by_name(self):
        t = self._make_tool_obj(title="MyTool", id_val="100")
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["MyTool"], ts)
        assert len(result) == 1
        assert result[0]["name"] == "MyTool"

    @pytest.mark.asyncio
    async def test_string_identifier_found_by_id(self):
        t = self._make_tool_obj(title="Other", id_val="myid")
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["myid"], ts)
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_string_identifier_not_found_placeholder(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details(["Unknown"], ts)
        assert len(result) == 1
        assert result[0]["name"] == "Unknown"
        assert result[0]["id"] == "Unknown"

    @pytest.mark.asyncio
    async def test_dict_identifier_found_by_name(self):
        t = self._make_tool_obj(title="Finder", id_val="200")
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details([{"name": "Finder"}], ts)
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_dict_identifier_found_by_id(self):
        t = self._make_tool_obj(title="Other", id_val="300")
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details([{"id": "300"}], ts)
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_dict_identifier_name_no_match_placeholder(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details(
            [{"name": "NoMatch", "id": "noid"}], ts
        )
        assert len(result) == 1
        assert result[0]["name"] == "NoMatch"
        assert result[0]["id"] == "noid"

    @pytest.mark.asyncio
    async def test_dict_identifier_name_no_match_no_id(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details([{"name": "NoMatch"}], ts)
        assert len(result) == 1
        assert result[0]["id"] == "NoMatch"

    @pytest.mark.asyncio
    async def test_dict_identifier_no_name_no_id_skipped(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details([{"description": "orphan"}], ts)
        assert len(result) == 0

    @pytest.mark.asyncio
    async def test_unknown_identifier_type_skipped(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details([12345], ts)
        assert len(result) == 0

    @pytest.mark.asyncio
    async def test_tool_with_model_dump(self):
        t = self._make_tool_obj(title="WithDump", id_val="400", has_model_dump=True)
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["WithDump"], ts)
        assert result[0]["name"] == "WithDump"

    @pytest.mark.asyncio
    async def test_tool_without_model_dump_uses_dict(self):
        t = self._make_tool_obj(title="NoDump", id_val="500", has_model_dump=False)
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["NoDump"], ts)
        assert len(result) == 1

    @pytest.mark.asyncio
    async def test_tool_missing_name_uses_title(self):
        t = Mock()
        t.title = "TitleFallback"
        t.id = "600"
        t.model_dump = Mock(return_value={"id": "600"})  # No 'name' key
        t.description = "d"
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["TitleFallback"], ts)
        assert result[0].get("name") == "TitleFallback"

    @pytest.mark.asyncio
    async def test_tool_missing_description_uses_attr(self):
        t = Mock()
        t.title = "DescFallback"
        t.id = "700"
        t.description = "attr_desc"
        t.model_dump = Mock(
            return_value={"name": "DescFallback", "id": "700"}
        )  # No 'description'
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(["DescFallback"], ts)
        assert result[0]["description"] == "attr_desc"

    @pytest.mark.asyncio
    async def test_exception_fallback_string_identifiers(self):
        ts = Mock()
        ts.get_all_tools = AsyncMock(side_effect=RuntimeError("service down"))
        result = await self.service._get_tool_details(["StrTool"], ts)
        assert len(result) == 1
        assert result[0]["name"] == "StrTool"

    @pytest.mark.asyncio
    async def test_exception_fallback_dict_identifiers(self):
        ts = Mock()
        ts.get_all_tools = AsyncMock(side_effect=RuntimeError("service down"))
        result = await self.service._get_tool_details(
            [{"name": "DictTool", "id": "did"}], ts
        )
        assert len(result) == 1
        assert result[0]["name"] == "DictTool"
        assert result[0]["id"] == "did"

    @pytest.mark.asyncio
    async def test_exception_fallback_dict_no_name(self):
        ts = Mock()
        ts.get_all_tools = AsyncMock(side_effect=RuntimeError("service down"))
        result = await self.service._get_tool_details([{"id": "xyz"}], ts)
        assert len(result) == 1
        assert result[0]["name"] == "Unknown"

    @pytest.mark.asyncio
    async def test_dict_identifier_with_description(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details(
            [{"name": "X", "description": "custom desc"}], ts
        )
        assert result[0]["description"] == "custom desc"

    @pytest.mark.asyncio
    async def test_dict_identifier_without_description(self):
        ts = self._make_tool_service([])
        result = await self.service._get_tool_details([{"name": "X"}], ts)
        assert "A tool named X" in result[0]["description"]

    @pytest.mark.asyncio
    async def test_dict_identifier_found_by_id_not_name(self):
        """Dict with id matching but name not matching uses id lookup."""
        t = self._make_tool_obj(title="RealName", id_val="300")
        ts = self._make_tool_service([t])
        result = await self.service._get_tool_details(
            [{"name": "WrongName", "id": "300"}], ts
        )
        assert len(result) == 1
