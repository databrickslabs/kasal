import logging
from typing import Any, List, Optional

from src.core.exceptions import ForbiddenError
from src.models.template import PromptTemplate
from src.repositories.template_repository import TemplateRepository
from src.schemas.template import PromptTemplateCreate, PromptTemplateUpdate
from src.seeds.prompt_templates import DEFAULT_TEMPLATES
from src.utils.permissions import is_system_admin
from src.utils.user_context import GroupContext

# Configure logging
logger = logging.getLogger(__name__)


class TemplateService:
    """
    Service for PromptTemplate with business logic.
    Handles prompt template management and operations.
    Uses dependency injection for better testability and modularity.
    """

    def __init__(self, session: Any):
        """
        Initialize the service with session.
        Uses dependency injection pattern for clean architecture.

        Args:
            session: Database session from dependency injection
        """
        self.session = session
        self.repository = TemplateRepository(session)

    # Removed factory method - using dependency injection instead

    async def find_all_templates_for_group(
        self, group_context: GroupContext
    ) -> List[PromptTemplate]:
        """
        Return a flat list of templates, one per base name, preferring the
        current group's row (same name) when it exists; otherwise the global row.
        Also ensures all default names exist (lazy base upsert from seeds) so the
        UI always shows the fixed set of prompt names.
        """
        all_templates = await self.repository.find_active_templates()
        by_name: dict[str, PromptTemplate] = {}
        primary_gid = group_context.primary_group_id if group_context else None

        # Index existing rows by (name, group_id)
        existing_by_key: dict[tuple[str, str | None], PromptTemplate] = {}
        for t in all_templates:
            existing_by_key[(t.name, t.group_id)] = t

        # Ensure base rows exist for all DEFAULT_TEMPLATES
        for seed in DEFAULT_TEMPLATES:
            name = seed["name"]
            base_key = (name, None)
            if base_key not in existing_by_key:
                try:
                    created = await self.repository.create(
                        {
                            "name": name,
                            "description": seed.get("description"),
                            "template": seed.get("template", ""),
                            "is_active": seed.get("is_active", True),
                            "group_id": None,
                            "created_by_email": None,
                        }
                    )
                    existing_by_key[base_key] = created
                except Exception as exc:
                    # A unique-constraint race: another request seeded the row first.
                    logger.debug("Could not seed base template %s: %s", name, exc)

        # Rebuild all_templates from index to include any lazy inserts
        all_templates = list(existing_by_key.values())

        # First pass: base as default
        for t in all_templates:
            if t.group_id is None and t.name not in by_name:
                by_name[t.name] = t
        # Second pass: prefer current group row if present
        if primary_gid:
            for t in all_templates:
                if t.group_id == primary_gid:
                    by_name[t.name] = t

        return list(by_name.values())

    async def find_all(self) -> List[PromptTemplate]:
        """
        Find all prompt templates.

        Returns:
            List of prompt templates
        """
        return await self.repository.find_active_templates()

    async def find_by_group(self, group_context: GroupContext) -> List[PromptTemplate]:
        """
        Find templates by group.

        Args:
            group_context: Group context with group IDs

        Returns:
            List of templates for the group
        """
        if not group_context or not group_context.group_ids:
            return []

        all_templates = await self.repository.find_active_templates()
        # Filter templates by group_id
        return [
            template
            for template in all_templates
            if template.group_id in group_context.group_ids
        ]

    async def get_template_with_group_check(
        self, id: int, group_context: GroupContext
    ) -> Optional[PromptTemplate]:
        """
        Get a template by ID with group verification.

        Args:
            id: ID of the template to get
            group_context: Group context with group IDs

        Returns:
            PromptTemplate if found and authorized, else None
        """
        return await self.get_with_group_check(id, group_context)

    async def get(self, id: int) -> Optional[PromptTemplate]:
        """
        Get a prompt template by ID.

        Args:
            id: ID of the template to get

        Returns:
            PromptTemplate if found, else None
        """
        return await self.repository.get(id)

    async def get_with_group_check(
        self, id: int, group_context: GroupContext
    ) -> Optional[PromptTemplate]:
        """
        Get a template with group verification.

        Global templates (group_id is None) are visible to all groups.
        """
        template = await self.repository.get(id)
        if not template:
            return None
        # Base/global template is visible to all
        if template.group_id is None:
            return template
        # Group-scoped template must match one of the user's groups
        if (
            group_context
            and group_context.group_ids
            and template.group_id in group_context.group_ids
        ):
            return template
        return None

    async def find_template_by_name_with_group(
        self, name: str, group_context: GroupContext
    ) -> Optional[PromptTemplate]:
        """
        Find a template by name with group verification.

        Args:
            name: Name to search for
            group_context: Group context with group IDs

        Returns:
            PromptTemplate if found and authorized, else None
        """
        return await self.find_by_name_with_group_check(name, group_context)

    async def find_by_name(
        self, name: str, group_context: Optional[GroupContext] = None
    ) -> Optional[PromptTemplate]:
        """
        Find a prompt template by name: the current group's own row when it has
        one, else the global row. Nothing else is returned.

        Args:
            name: Name to search for
            group_context: The caller's group; without one, the global row only

        Returns:
            PromptTemplate if found, else None
        """
        gid = group_context.primary_group_id if group_context else None
        return await self.repository.find_by_name(name, gid)

    async def find_by_name_with_group_check(
        self, name: str, group_context: Optional[GroupContext]
    ) -> Optional[PromptTemplate]:
        """
        Find a template by name with group semantics:
        - Prefer the current group's same-name row
        - Else return the global/base row (group_id is NULL)
        - If neither exists, lazily create the base from DEFAULT_TEMPLATES (if defined)
        """
        gid = group_context.primary_group_id if group_context else None
        if gid:
            grp = await self.repository.find_by_name_and_group(name, gid)
            if grp:
                return grp
        # fallback to base
        base = await self.repository.find_by_name_and_group(name, None)
        if base:
            return base
        # lazily seed base from DEFAULT_TEMPLATES if available
        try:
            seed = next((t for t in DEFAULT_TEMPLATES if t["name"] == name), None)
            if seed:
                created = await self.repository.create(
                    {
                        "name": seed["name"],
                        "description": seed.get("description"),
                        "template": seed.get("template", ""),
                        "is_active": seed.get("is_active", True),
                        "group_id": None,
                        "created_by_email": None,
                    }
                )
                return created
        except Exception as exc:
            logger.warning("Could not lazily seed template %s: %s", name, exc)
        return None

    async def create_template_with_group(
        self, template_data: PromptTemplateCreate, group_context: GroupContext
    ) -> PromptTemplate:
        """
        Create a new template with group assignment.

        Args:
            template_data: Data for the new template
            group_context: Group context with group IDs

        Returns:
            Created PromptTemplate
        """
        template = await self.create_with_group(template_data, group_context)
        # Repository handles flush, session handles commit
        return template

    async def create_template(
        self, template_data: PromptTemplateCreate
    ) -> PromptTemplate:
        """
        Create a new prompt template.

        Args:
            template_data: Data for the new template

        Returns:
            Created PromptTemplate
        """
        template_dict = template_data.model_dump()
        result = await self.repository.create(template_dict)
        await TemplateService.invalidate_template_cache()
        return result

    async def create_with_group(
        self, template_data: PromptTemplateCreate, group_context: GroupContext
    ) -> PromptTemplate:
        """
        Create a template with group assignment.

        Args:
            template_data: Data for the new template
            group_context: Group context with group IDs

        Returns:
            Created PromptTemplate
        """
        template_dict = template_data.model_dump()

        # Add group information
        if group_context and group_context.is_valid():
            template_dict["group_id"] = group_context.primary_group_id
            template_dict["created_by_email"] = group_context.group_email

        result = await self.repository.create(template_dict)
        await TemplateService.invalidate_template_cache()
        return result

    # Removed UoW-based class method - use instance method instead

    # Removed UoW-based class method - use instance method instead

    async def update_template(
        self, id: int, template_data: PromptTemplateUpdate
    ) -> Optional[PromptTemplate]:
        """
        Update an existing prompt template.

        Args:
            id: ID of the template to update
            template_data: Updated data for the template

        Returns:
            Updated PromptTemplate if found, else None
        """
        update_data = template_data.model_dump(exclude_unset=True)
        result = await self.repository.update_template(id, update_data)
        await TemplateService.invalidate_template_cache()
        return result

    async def update_with_group_check(
        self,
        id: int,
        template_data: PromptTemplateUpdate,
        group_context: Optional[GroupContext],
    ) -> Optional[PromptTemplate]:
        """
        Update semantics aligned with flat list and same-name overrides:
        - If the row belongs to the current group, update it in place
        - Else, upsert a same-name row scoped to the current group_id
          (do not mutate the base/other-group record)
        """
        original = await self.repository.get(id)
        if not original:
            return None

        current_group_id = group_context.primary_group_id if group_context else None
        current_email = group_context.group_email if group_context else None

        # If record already belongs to this group, update it directly
        if current_group_id and original.group_id == current_group_id:
            update_data = template_data.model_dump(exclude_unset=True)
            update_data.pop("name", None)  # prevent cross-scope renames
            result = await self.repository.update_template(id, update_data)
            await TemplateService.invalidate_template_cache()
            return result

        # Otherwise, upsert the group-scoped row with the same name
        if not current_group_id:
            return None

        existing_group_row = await self.repository.find_by_name_and_group(
            original.name, current_group_id
        )

        incoming = template_data.model_dump(exclude_unset=True)
        incoming.pop("name", None)

        if existing_group_row:
            result = await self.repository.update_template(
                existing_group_row.id, incoming
            )
            await TemplateService.invalidate_template_cache()
            return result
        else:
            create_payload = {
                "name": original.name,
                "description": incoming.get("description", original.description),
                "template": incoming.get("template", original.template),
                "is_active": incoming.get("is_active", True),
                "group_id": current_group_id,
                "created_by_email": current_email,
            }
            result = await self.repository.create(create_payload)
            await TemplateService.invalidate_template_cache()
            return result

    # Removed UoW-based class method - use instance method instead

    # Removed UoW-based class method - use instance method instead

    async def delete_template(self, id: int) -> bool:
        """
        Delete a prompt template.

        Args:
            id: ID of the template to delete

        Returns:
            True if deleted, False if not found
        """
        result = await self.repository.delete(id)
        await TemplateService.invalidate_template_cache()
        return result

    async def delete_with_group_check(
        self, id: int, group_context: GroupContext
    ) -> bool:
        """
        Delete a template with group verification.

        Args:
            id: ID of the template to delete
            group_context: Group context with group IDs

        Returns:
            True if deleted, False if not found or not authorized

        Raises:
            ForbiddenError: for a global template (no group) unless the caller
                is a system admin — it is every workspace's template
        """
        # First check if template exists and belongs to group
        template = await self.get_with_group_check(id, group_context)
        if not template:
            return False
        if template.group_id is None and not is_system_admin(group_context):
            raise ForbiddenError("Only system admins can delete global templates")

        result = await self.repository.delete(id)
        await TemplateService.invalidate_template_cache()
        return result

    # Removed UoW-based class method - use instance method instead

    # Removed UoW-based class method - use instance method instead

    async def delete_all_templates(self) -> int:
        """
        Delete all prompt templates.

        Returns:
            Number of templates deleted
        """
        result = await self.repository.delete_all()
        await TemplateService.invalidate_template_cache()
        return result

    async def delete_all_for_group_internal(self, group_context: GroupContext) -> int:
        """
        Delete all templates for a specific group.

        Args:
            group_context: Group context with group IDs

        Returns:
            Number of templates deleted
        """
        if not group_context or not group_context.group_ids:
            return 0

        # Find all templates for the group
        templates = await self.find_by_group(group_context)

        # Delete each template
        count = 0
        for template in templates:
            if await self.repository.delete(template.id):
                count += 1

        return count

    # Removed UoW-based class method - use instance method instead

    # Removed UoW-based class method - use instance method instead

    async def reset_templates(self) -> int:
        """
        Reset templates to default values.

        Returns:
            Number of templates reset
        """
        # Delete all existing templates
        await self.delete_all_templates()

        # Create default templates
        count = 0
        for template in DEFAULT_TEMPLATES:
            await self.create_template(PromptTemplateCreate(**template))
            count += 1

        return count

    async def reset_templates_with_group(self, group_context: GroupContext) -> int:
        """
        Reset templates to default values for a specific group WITHOUT
        changing global ownership. Keeps defaults global/visible to all.

        Uses upsert pattern on the base templates only (no group_id writes).
        """
        count = 0

        for template_data in DEFAULT_TEMPLATES:
            try:
                # Always resolve against base/global row
                existing_template = await self.repository.find_by_name_and_group(
                    template_data["name"], None
                )

                if existing_template:
                    # Update base/default content only; do NOT set group_id/created_by_email
                    update_data = {
                        "description": template_data["description"],
                        "template": template_data["template"],
                        "is_active": template_data["is_active"],
                    }
                    await self.repository.update_template(
                        existing_template.id, update_data
                    )
                    logger.debug(f"Updated base template: {template_data['name']}")
                    count += 1
                else:
                    # Create new base template (no group assignment)
                    template_create = PromptTemplateCreate(**template_data)
                    await self.create_template(template_create)
                    logger.debug(f"Created base template: {template_data['name']}")
                    count += 1
            except Exception as e:
                logger.error(
                    f"Failed to reset template {template_data['name']}: {str(e)}"
                )
                continue

        return count

    async def _get_template_content_instance(
        self,
        name: str,
        default_template: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> str:
        """
        Get the content of a template by name (instance method).

        Args:
            name: Name of the template
            default_template: Default template to use if not found
            group_context: The caller's group (see :meth:`find_by_name`)

        Returns:
            Template content
        """
        try:
            template = await self.find_by_name(name, group_context)
            if template:
                return template.template
            elif default_template:
                return default_template
            else:
                logger.warning(f"No template found for name: {name}")
                return ""
        except Exception as e:
            logger.error(f"Error getting template content: {str(e)}")
            if default_template:
                return default_template
            return ""

    async def get_template_content(
        self,
        name: str,
        default_template: Optional[str] = None,
        group_context: Optional[GroupContext] = None,
    ) -> str:
        """
        Get the content of a template by name.

        Args:
            name: Name of the template
            default_template: Default template to use if not found
            group_context: The caller's group. Its own row wins; without one,
                only the global row is read

        Returns:
            Template content
        """
        return await self._get_template_content_instance(
            name, default_template, group_context
        )

    async def _get_effective_template_content_instance(
        self, name: str, group_context: Optional[GroupContext]
    ) -> str:
        """
        Get effective template content for current group: prefer the group's
        same-name row; if absent, fall back to the global/base row.

        TTL-cached per (group, name): this runs before every LLM interaction
        (intent, plan, per-agent, per-task, run naming) and templates
        essentially never change. Failures are never cached.
        """
        from src.core.cache import template_cache

        gid = group_context.primary_group_id if group_context else None
        cache_group = gid or "__base__"
        cached: Optional[str] = await template_cache.get(cache_group, f"tpl:{name}")
        if cached is not None:
            return cached
        try:
            content = ""
            if gid:
                grp = await self.repository.find_by_name_and_group(name, gid)
                if grp and grp.template:
                    content = grp.template
            if not content:
                base = await self.repository.find_by_name_and_group(name, None)
                content = base.template if base and base.template else ""
            await template_cache.set(cache_group, f"tpl:{name}", content)
            return content
        except Exception as e:
            logger.error(f"Error resolving effective template for {name}: {e}")
            return ""

    @staticmethod
    async def get_effective_template_content(
        name: str, group_context: Optional[GroupContext]
    ) -> str:
        """
        Static helper to retrieve composed template content for the current group/user.

        Checks the TTL cache BEFORE opening a DB session, so the hot path
        (dispatcher + generation services, called per LLM interaction) usually
        costs a dict lookup instead of a session + 2 queries.
        """
        from src.core.cache import template_cache

        gid = group_context.primary_group_id if group_context else None
        cached: Optional[str] = await template_cache.get(
            gid or "__base__", f"tpl:{name}"
        )
        if cached is not None:
            return cached

        from contextlib import asynccontextmanager

        from src.db.database_router import get_smart_db_session

        # A context manager, not `async for`: a return inside the loop abandoned
        # the router generator, and left this task's request session pointing at it.
        async with asynccontextmanager(get_smart_db_session)() as session:
            service = TemplateService(session)
            return await service._get_effective_template_content_instance(
                name, group_context
            )
        return ""  # unreachable; mypy cannot tell the context manager re-raises

    @staticmethod
    async def invalidate_template_cache() -> None:
        """Clear the resolved-template cache after any template mutation.

        Resolution mixes group + base rows (a base-row edit changes every
        group's effective content), so a full clear is the only safe policy.
        """
        from src.core.cache import template_cache

        await template_cache.clear()
