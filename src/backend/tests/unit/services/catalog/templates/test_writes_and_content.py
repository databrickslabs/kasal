"""TemplateService: create, update, delete and reset, and template content with its cache."""

from unittest.mock import patch

import pytest

from src.schemas.template import PromptTemplateCreate, PromptTemplateUpdate
from src.services.catalog.templates import TemplateService

from .support import make_gc, make_svc, make_template


class TestCreateTemplate:
    @pytest.mark.asyncio
    async def test_create_template(self):
        svc = make_svc()
        data = PromptTemplateCreate(
            name="t1", description="d", template="content", is_active=True
        )
        result = await svc.create_template(data)
        assert result.name == "t1"

    @pytest.mark.asyncio
    async def test_create_with_group_assigns_group(self):
        svc = make_svc()
        data = PromptTemplateCreate(
            name="t3", description="d", template="c", is_active=True
        )
        gc = make_gc(primary="g1", email="u@test.com")
        result = await svc.create_with_group(data, gc)
        assert result.group_id == "g1"
        assert result.created_by_email == "u@test.com"

    @pytest.mark.asyncio
    async def test_create_template_with_group_delegates(self):
        svc = make_svc()
        data = PromptTemplateCreate(
            name="t4", description="d", template="c", is_active=True
        )
        gc = make_gc(primary="g1")
        result = await svc.create_template_with_group(data, gc)
        assert result is not None


class TestUpdateTemplate:
    @pytest.mark.asyncio
    async def test_update_template_calls_repo(self):
        svc = make_svc()
        data = PromptTemplateUpdate(template="new content")
        result = await svc.update_template(1, data)
        assert result.template == "new content"

    @pytest.mark.asyncio
    async def test_update_with_group_check_returns_none_when_not_found(self):
        svc = make_svc()
        svc.repository._get_return = None
        data = PromptTemplateUpdate(template="x")
        result = await svc.update_with_group_check(1, data, make_gc())
        assert result is None

    @pytest.mark.asyncio
    async def test_update_with_group_check_own_group(self):
        svc = make_svc()
        t = make_template(group_id="g1")
        svc.repository._get_return = t
        data = PromptTemplateUpdate(template="updated")
        gc = make_gc(primary="g1")
        result = await svc.update_with_group_check(1, data, gc)
        assert result is not None

    @pytest.mark.asyncio
    async def test_update_with_group_check_no_current_group(self):
        svc = make_svc()
        t = make_template(group_id="g2")
        svc.repository._get_return = t
        data = PromptTemplateUpdate(template="x")
        gc = make_gc(primary=None)
        gc.primary_group_id = None
        result = await svc.update_with_group_check(1, data, gc)
        assert result is None

    @pytest.mark.asyncio
    async def test_update_with_group_check_upserts_new_group_row(self):
        svc = make_svc()
        original = make_template(id=1, name="t", group_id=None, template="old")
        svc.repository._get_return = original
        svc.repository._find_by_name_and_group_return = None  # no existing group row
        data = PromptTemplateUpdate(template="new")
        gc = make_gc(primary="g1", email="u@test.com")
        result = await svc.update_with_group_check(1, data, gc)
        assert result is not None

    @pytest.mark.asyncio
    async def test_update_with_group_check_updates_existing_group_row(self):
        svc = make_svc()
        original = make_template(id=1, name="t", group_id=None)
        existing_group = make_template(id=2, name="t", group_id="g1")
        svc.repository._get_return = original
        svc.repository._find_by_name_and_group_return = existing_group
        data = PromptTemplateUpdate(template="newer")
        gc = make_gc(primary="g1")
        result = await svc.update_with_group_check(1, data, gc)
        assert result is not None


class TestDeleteTemplate:
    @pytest.mark.asyncio
    async def test_delete_template_returns_true(self):
        svc = make_svc()
        result = await svc.delete_template(1)
        assert result is True

    @pytest.mark.asyncio
    async def test_delete_with_group_check_returns_false_when_not_found(self):
        svc = make_svc()
        svc.repository._get_return = None
        result = await svc.delete_with_group_check(1, make_gc())
        assert result is False

    @pytest.mark.asyncio
    async def test_delete_with_group_check_authorized(self):
        svc = make_svc()
        t = make_template(group_id="g1")
        svc.repository._get_return = t
        result = await svc.delete_with_group_check(1, make_gc(group_ids=["g1"]))
        assert result is True

    @pytest.mark.asyncio
    async def test_delete_all_templates_returns_count(self):
        svc = make_svc()
        svc.repository.active_templates = [make_template(), make_template(id=2)]
        result = await svc.delete_all_templates()
        assert isinstance(result, int)


class TestDeleteAllForGroup:
    @pytest.mark.asyncio
    async def test_returns_zero_when_no_context(self):
        svc = make_svc()
        assert await svc.delete_all_for_group_internal(None) == 0

    @pytest.mark.asyncio
    async def test_returns_zero_when_no_group_ids(self):
        svc = make_svc()
        gc = make_gc(group_ids=[])
        gc.group_ids = []
        assert await svc.delete_all_for_group_internal(gc) == 0

    @pytest.mark.asyncio
    async def test_deletes_group_templates(self):
        svc = make_svc()
        t = make_template(id=1, group_id="g1")
        svc.repository.active_templates = [t]
        gc = make_gc(group_ids=["g1"])
        count = await svc.delete_all_for_group_internal(gc)
        assert count == 1


class TestResetTemplates:
    @pytest.mark.asyncio
    async def test_reset_templates_creates_defaults(self):
        svc = make_svc()
        seeds = [
            {"name": "s1", "description": "d", "template": "t", "is_active": True},
            {"name": "s2", "description": "d", "template": "t", "is_active": True},
        ]
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", seeds):
            count = await svc.reset_templates()
        assert count == 2

    @pytest.mark.asyncio
    async def test_reset_with_group_updates_existing(self):
        svc = make_svc()
        existing_t = make_template(name="s1", group_id=None)
        svc.repository._find_by_name_and_group_return = existing_t
        seeds = [
            {
                "name": "s1",
                "description": "new desc",
                "template": "new tmpl",
                "is_active": True,
            },
        ]
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", seeds):
            gc = make_gc(primary="g1")
            count = await svc.reset_templates_with_group(gc)
        assert count == 1

    @pytest.mark.asyncio
    async def test_reset_with_group_creates_new_base(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None
        seeds = [
            {
                "name": "brand-new",
                "description": "d",
                "template": "t",
                "is_active": True,
            },
        ]
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", seeds):
            gc = make_gc(primary="g1")
            count = await svc.reset_templates_with_group(gc)
        assert count == 1

    @pytest.mark.asyncio
    async def test_reset_with_group_handles_exception(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None

        async def failing_create(data):
            raise Exception("DB error")

        svc.repository.create = failing_create
        seeds = [
            {"name": "err-seed", "description": "d", "template": "t", "is_active": True}
        ]
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", seeds):
            gc = make_gc(primary="g1")
            count = await svc.reset_templates_with_group(gc)
        assert count == 0


class TestGetTemplateContent:
    @pytest.mark.asyncio
    async def test_returns_template_content(self):
        svc = make_svc()
        t = make_template(template="hello world")
        svc.repository._find_by_name_return = t
        result = await svc.get_template_content("my-template")
        assert result == "hello world"

    @pytest.mark.asyncio
    async def test_returns_default_when_not_found(self):
        svc = make_svc()
        svc.repository._find_by_name_return = None
        result = await svc.get_template_content("missing", default_template="default")
        assert result == "default"

    @pytest.mark.asyncio
    async def test_returns_empty_string_when_not_found_no_default(self):
        svc = make_svc()
        svc.repository._find_by_name_return = None
        result = await svc.get_template_content("missing")
        assert result == ""

    @pytest.mark.asyncio
    async def test_returns_default_on_exception(self):
        svc = make_svc()

        async def raise_find(name):
            raise Exception("db error")

        svc.repository.find_by_name = raise_find
        result = await svc.get_template_content("x", default_template="fallback")
        assert result == "fallback"

    @pytest.mark.asyncio
    async def test_returns_empty_on_exception_no_default(self):
        svc = make_svc()

        async def raise_find(name):
            raise Exception("db error")

        svc.repository.find_by_name = raise_find
        result = await svc.get_template_content("x")
        assert result == ""


class TestGetEffectiveTemplateContent:
    @pytest.mark.asyncio
    async def test_returns_group_template_content(self):
        svc = make_svc()
        group_t = make_template(template="group content", group_id="g1")

        async def find_by_name_and_group(name, gid):
            if gid == "g1":
                return group_t
            return None

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")
        result = await svc._get_effective_template_content_instance("t1", gc)
        assert result == "group content"

    @pytest.mark.asyncio
    async def test_falls_back_to_base_template(self):
        svc = make_svc()
        base_t = make_template(template="base content", group_id=None)

        async def find_by_name_and_group(name, gid):
            if gid is None:
                return base_t
            return None

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")
        result = await svc._get_effective_template_content_instance("t1", gc)
        assert result == "base content"

    @pytest.mark.asyncio
    async def test_returns_empty_string_when_no_context(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None
        result = await svc._get_effective_template_content_instance("t1", None)
        assert result == ""

    @pytest.mark.asyncio
    async def test_returns_empty_string_on_exception(self):
        svc = make_svc()

        async def failing(name, gid):
            raise Exception("db error")

        svc.repository.find_by_name_and_group = failing
        gc = make_gc(primary="g1")
        result = await svc._get_effective_template_content_instance("t1", gc)
        assert result == ""


class TestTemplateContentCache:
    """Resolving a template costs 2 DB queries and runs before EVERY LLM
    interaction — repeats within the TTL must be served from the cache, and
    any template mutation must drop it."""

    @pytest.mark.asyncio
    async def test_repeat_resolution_hits_the_cache(self):
        svc = make_svc()
        calls = {"n": 0}
        base_t = make_template(template="cached content", group_id=None)

        async def find_by_name_and_group(name, gid):
            calls["n"] += 1
            return base_t if gid is None else None

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")

        first = await svc._get_effective_template_content_instance("t-cache", gc)
        second = await svc._get_effective_template_content_instance("t-cache", gc)
        third = await svc._get_effective_template_content_instance("t-cache", gc)

        assert first == second == third == "cached content"
        assert calls["n"] == 2  # group miss + base hit, ONCE — repeats were free

    @pytest.mark.asyncio
    async def test_cache_is_group_scoped(self):
        svc = make_svc()
        group_t = make_template(template="g1 content", group_id="g1")
        base_t = make_template(template="base content", group_id=None)

        async def find_by_name_and_group(name, gid):
            if gid == "g1":
                return group_t
            return base_t if gid is None else None

        svc.repository.find_by_name_and_group = find_by_name_and_group

        assert (
            await svc._get_effective_template_content_instance(
                "t-scope", make_gc(primary="g1")
            )
            == "g1 content"
        )
        # A different group must NOT see g1's cached content.
        assert (
            await svc._get_effective_template_content_instance(
                "t-scope", make_gc(primary="g2")
            )
            == "base content"
        )

    @pytest.mark.asyncio
    async def test_mutation_invalidates_the_cache(self):
        svc = make_svc()
        content = {"value": "before"}

        async def find_by_name_and_group(name, gid):
            return (
                make_template(template=content["value"], group_id=None)
                if gid is None
                else None
            )

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")

        assert (
            await svc._get_effective_template_content_instance("t-inv", gc) == "before"
        )
        content["value"] = "after"
        # Still cached until a mutation clears it...
        assert (
            await svc._get_effective_template_content_instance("t-inv", gc) == "before"
        )
        await TemplateService.invalidate_template_cache()
        assert (
            await svc._get_effective_template_content_instance("t-inv", gc) == "after"
        )

    @pytest.mark.asyncio
    async def test_failures_are_not_cached(self):
        svc = make_svc()
        attempts = {"n": 0}

        async def find_by_name_and_group(name, gid):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("db blip")
            return (
                make_template(template="recovered", group_id=None)
                if gid is None
                else None
            )

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")

        assert await svc._get_effective_template_content_instance("t-fail", gc) == ""
        # The failure was NOT cached — the next call retries and succeeds.
        assert (
            await svc._get_effective_template_content_instance("t-fail", gc)
            == "recovered"
        )
