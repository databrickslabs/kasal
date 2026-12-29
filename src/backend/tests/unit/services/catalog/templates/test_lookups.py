"""TemplateService: finding and getting templates, with and without a group."""

from unittest.mock import patch

import pytest

from .support import make_gc, make_svc, make_template


class TestFindAll:

    @pytest.mark.asyncio
    async def test_find_all_returns_active_templates(self):
        svc = make_svc()
        t = make_template(id=2, name="other")
        svc.repository.active_templates = [t]
        result = await svc.find_all()
        assert result == [t]


class TestFindAllTemplatesForGroup:
    @pytest.mark.asyncio
    async def test_returns_group_template_over_global(self):
        svc = make_svc()
        global_t = make_template(id=1, name="prompt", group_id=None)
        group_t = make_template(id=2, name="prompt", group_id="g1")
        svc.repository.active_templates = [global_t, group_t]
        # No DEFAULT_TEMPLATES seeds needed: both keys exist
        svc.repository._find_by_name_and_group_return = global_t

        gc = make_gc(group_ids=["g1"])
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", []):
            result = await svc.find_all_templates_for_group(gc)
        names = [t.name for t in result]
        assert "prompt" in names
        # The group-scoped one should take precedence
        ids = [t.id for t in result]
        assert 2 in ids

    @pytest.mark.asyncio
    async def test_creates_base_row_if_missing(self):
        svc = make_svc()
        svc.repository.active_templates = []
        gc = make_gc(group_ids=["g1"])
        seed = {
            "name": "new-seed",
            "description": "d",
            "template": "t",
            "is_active": True,
        }
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", [seed]):
            await svc.find_all_templates_for_group(gc)
        # Should have tried to create the base template
        assert len(svc.repository.created) >= 1

    @pytest.mark.asyncio
    async def test_handles_create_exception_gracefully(self):
        svc = make_svc()
        svc.repository.active_templates = []
        gc = make_gc(group_ids=["g1"])
        seed = {
            "name": "failing-seed",
            "description": "d",
            "template": "t",
            "is_active": True,
        }

        async def failing_create(data):
            raise Exception("unique constraint violated")

        svc.repository.create = failing_create
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", [seed]):
            # Should not raise
            await svc.find_all_templates_for_group(gc)


class TestFindByGroup:
    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_context(self):
        svc = make_svc()
        assert await svc.find_by_group(None) == []

    @pytest.mark.asyncio
    async def test_returns_empty_when_no_group_ids(self):
        svc = make_svc()
        gc = make_gc(group_ids=[])
        gc.group_ids = []
        assert await svc.find_by_group(gc) == []

    @pytest.mark.asyncio
    async def test_filters_by_group_id(self):
        svc = make_svc()
        t_g1 = make_template(id=1, name="t1", group_id="g1")
        t_g2 = make_template(id=2, name="t2", group_id="g2")
        svc.repository.active_templates = [t_g1, t_g2]
        gc = make_gc(group_ids=["g1"])
        result = await svc.find_by_group(gc)
        assert result == [t_g1]


class TestGet:
    @pytest.mark.asyncio
    async def test_get_returns_template(self):
        svc = make_svc()
        t = make_template()
        svc.repository._get_return = t
        result = await svc.get(1)
        assert result == t

    @pytest.mark.asyncio
    async def test_get_with_group_check_global_visible(self):
        svc = make_svc()
        t = make_template(group_id=None)
        svc.repository._get_return = t
        result = await svc.get_with_group_check(1, make_gc())
        assert result == t

    @pytest.mark.asyncio
    async def test_get_with_group_check_matching_group(self):
        svc = make_svc()
        t = make_template(group_id="g1")
        svc.repository._get_return = t
        result = await svc.get_with_group_check(1, make_gc(group_ids=["g1"]))
        assert result == t

    @pytest.mark.asyncio
    async def test_get_with_group_check_non_matching_group(self):
        svc = make_svc()
        t = make_template(group_id="g2")
        svc.repository._get_return = t
        result = await svc.get_with_group_check(1, make_gc(group_ids=["g1"]))
        assert result is None

    @pytest.mark.asyncio
    async def test_get_with_group_check_not_found(self):
        svc = make_svc()
        svc.repository._get_return = None
        result = await svc.get_with_group_check(99, make_gc())
        assert result is None


class TestFindByName:
    @pytest.mark.asyncio
    async def test_find_by_name_returns_template(self):
        svc = make_svc()
        t = make_template(name="my-template")
        svc.repository._find_by_name_return = t
        result = await svc.find_by_name("my-template")
        assert result == t


class TestFindByNameWithGroupCheck:
    @pytest.mark.asyncio
    async def test_returns_group_row_when_exists(self):
        svc = make_svc()
        group_t = make_template(name="prompt", group_id="g1")
        svc.repository._find_by_name_and_group_return = group_t
        gc = make_gc(primary="g1")
        result = await svc.find_by_name_with_group_check("prompt", gc)
        assert result == group_t

    @pytest.mark.asyncio
    async def test_falls_back_to_base_row(self):
        svc = make_svc()
        base_t = make_template(name="prompt", group_id=None)
        call_count = 0

        async def find_by_name_and_group(name, gid):
            nonlocal call_count
            call_count += 1
            if gid is None:
                return base_t
            return None

        svc.repository.find_by_name_and_group = find_by_name_and_group
        gc = make_gc(primary="g1")
        result = await svc.find_by_name_with_group_check("prompt", gc)
        assert result == base_t

    @pytest.mark.asyncio
    async def test_lazy_seeds_from_defaults_when_not_found(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None

        created_t = make_template(name="seed-template")

        async def mock_create(data):
            return created_t

        svc.repository.create = mock_create

        gc = make_gc(primary="g1")
        seed = {
            "name": "seed-template",
            "description": "d",
            "template": "t",
            "is_active": True,
        }
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", [seed]):
            result = await svc.find_by_name_with_group_check("seed-template", gc)
        assert result == created_t

    @pytest.mark.asyncio
    async def test_returns_none_when_not_in_defaults(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None
        gc = make_gc(primary="g1")
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", []):
            result = await svc.find_by_name_with_group_check("unknown", gc)
        assert result is None

    @pytest.mark.asyncio
    async def test_seed_creation_exception_returns_none(self):
        svc = make_svc()
        svc.repository._find_by_name_and_group_return = None

        async def failing_create(data):
            raise Exception("DB error")

        svc.repository.create = failing_create
        gc = make_gc(primary="g1")
        seed = {
            "name": "seed-fail",
            "description": "d",
            "template": "t",
            "is_active": True,
        }
        with patch("src.services.catalog.templates.DEFAULT_TEMPLATES", [seed]):
            result = await svc.find_by_name_with_group_check("seed-fail", gc)
        assert result is None


class TestFindTemplateByNameWithGroup:
    @pytest.mark.asyncio
    async def test_delegates(self):
        svc = make_svc()
        t = make_template(name="specific")
        svc.repository._find_by_name_and_group_return = t
        gc = make_gc(primary="g1")
        result = await svc.find_template_by_name_with_group("specific", gc)
        assert result == t

    @pytest.mark.asyncio
    async def test_get_template_with_group_check_delegates(self):
        svc = make_svc()
        t = make_template(group_id=None)
        svc.repository._get_return = t
        result = await svc.get_template_with_group_check(1, make_gc())
        assert result == t
