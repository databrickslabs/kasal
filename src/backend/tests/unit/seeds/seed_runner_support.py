"""Helpers shared by the seed runner tests."""

from collections import OrderedDict
from unittest.mock import AsyncMock


def make_seeders_dict(*names: str) -> dict:
    """Return an OrderedDict of {name: AsyncMock()} for predictable iteration."""
    return OrderedDict((n, AsyncMock()) for n in names)
