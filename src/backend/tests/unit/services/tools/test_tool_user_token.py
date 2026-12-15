"""resolve_user_token: config, factory, request, group context — in that order."""

from types import SimpleNamespace
from unittest.mock import patch

from src.services.tools.tool_user_token import resolve_user_token


def _context(token=None, group_token=None):
    group = SimpleNamespace(access_token=group_token) if group_token else None
    return patch(
        "src.utils.user_context.UserContext",
        get_user_token=lambda: token,
        get_group_context=lambda: group,
    )


def test_the_tool_config_wins():
    with _context("request"):
        assert resolve_user_token({"user_token": "config"}, "factory", "T") == "config"


def test_then_the_factory_token():
    with _context("request"):
        assert resolve_user_token({}, "factory", "T") == "factory"


def test_then_the_request_then_the_group_context():
    with _context("request", "group"):
        assert resolve_user_token({}, None, "T") == "request"
    with _context(None, "group"):
        assert resolve_user_token({}, None, "T") == "group"


def test_none_means_the_teamspace_pat():
    with _context():
        assert resolve_user_token({}, None, "T") is None
