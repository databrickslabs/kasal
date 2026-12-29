"""The fake repository and builders shared by the TemplateService suites."""

from types import SimpleNamespace
from unittest.mock import MagicMock

from src.services.catalog.templates import TemplateService
from src.utils.user_context import GroupContext


def make_template(
    id=1,
    name="test-template",
    group_id=None,
    template="content",
    description="desc",
    is_active=True,
):
    return SimpleNamespace(
        id=id,
        name=name,
        group_id=group_id,
        template=template,
        description=description,
        is_active=is_active,
    )


class FakeRepo:
    def __init__(self):
        self._get_return = None
        self._find_by_name_return = None
        self._find_by_name_and_group_return = None
        self.active_templates = []
        self.created = []
        self.updated = []
        self.deleted = []

    async def get(self, id):
        return self._get_return

    async def create(self, data):
        ns = SimpleNamespace(id=len(self.created) + 1, **data)
        self.created.append(ns)
        return ns

    async def update_template(self, id, data):
        result = SimpleNamespace(id=id, **data)
        self.updated.append(result)
        return result

    async def delete(self, id):
        self.deleted.append(id)
        return True

    async def delete_all(self):
        return len(self.active_templates)

    async def find_by_name(self, name, group_id=None):
        return self._find_by_name_return

    async def find_by_name_and_group(self, name, group_id):
        return self._find_by_name_and_group_return

    async def find_active_templates(self):
        return self.active_templates


def make_svc():
    svc = TemplateService(session=MagicMock())
    svc.repository = FakeRepo()
    return svc


def make_gc(group_ids=None, primary=None, email=None):
    gc = MagicMock(spec=GroupContext)
    gc.group_ids = group_ids or ["g1"]
    gc.primary_group_id = primary or (group_ids[0] if group_ids else "g1")
    gc.group_email = email or "u@e.com"
    gc.is_valid = MagicMock(return_value=True)
    return gc
