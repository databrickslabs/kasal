"""Builders shared by the ToolFactory credential and creation tests."""

from unittest.mock import MagicMock


def make_factory(config=None, api_keys_service=None, user_token=None):
    from src.services.tools.tool_factory import ToolFactory

    return ToolFactory(
        config=config or {"group_id": "grp-1"},
        api_keys_service=api_keys_service,
        user_token=user_token,
    )


def tool_info(title, tool_id=1, config=None):
    t = MagicMock()
    t.title = title
    t.id = tool_id
    t.config = config or {}
    return t


def mock_tool_cls():
    cls = MagicMock()
    cls.return_value = MagicMock()
    return cls


def make_tool_info(title="MyTool", tool_id=42, config=None, base_config=None):
    t = MagicMock()
    t.title = title
    t.id = tool_id
    t.config = base_config if base_config is not None else (config or {})
    return t
