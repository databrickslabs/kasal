from typing import List, Optional, Union
from uuid import UUID

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.crew import Crew
from src.repositories.base_repository import BaseRepository


class CrewRepository(BaseRepository[Crew]):
    """
    Repository for Crew model with custom query methods.
    Inherits base CRUD operations from BaseRepository.
    """

    def __init__(self, session: AsyncSession):
        """
        Initialize the repository with session.

        Args:
            session: SQLAlchemy async session
        """
        super().__init__(Crew, session)

    async def find_by_name(self, name: str) -> Optional[Crew]:
        """
        Find a crew by name.

        Args:
            name: Name to search for

        Returns:
            Crew if found, else None
        """
        query = select(self.model).where(self.model.name == name)
        result = await self.session.execute(query)
        return result.scalars().first()

    async def find_all(self) -> List[Crew]:
        """
        Find all crews.

        Returns:
            List of all crews
        """
        query = select(self.model)
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def find_by_name_and_group(
        self, name: str, group_ids: List[str], exclude_id: Optional[UUID] = None
    ) -> Optional[Crew]:
        """
        Find a crew by name within the given groups.

        Args:
            name: Name to search for
            group_ids: List of group IDs to filter by
            exclude_id: Optional crew ID to exclude (for updates)

        Returns:
            Crew if found, else None
        """
        if not group_ids:
            return None

        conditions = [self.model.name == name, self.model.group_id.in_(group_ids)]
        if exclude_id is not None:
            conditions.append(self.model.id != exclude_id)

        query = select(self.model).where(*conditions)
        result = await self.session.execute(query)
        return result.scalars().first()

    async def find_by_ids(self, crew_ids: List[Union[UUID, str]]) -> List[Crew]:
        """Crews for a set of ids, in one query.

        Mirrors ``FlowRepository.find_by_ids``, and exists for the same caller:
        the publication catalogue holds ids from another table and must not
        issue one read per published capability. Ids that are not valid UUIDs
        are skipped rather than raising — a bad value should narrow the result,
        not fail the read that renders every external surface.
        """
        parsed: List[UUID] = []
        for crew_id in crew_ids:
            if isinstance(crew_id, UUID):
                parsed.append(crew_id)
                continue
            try:
                parsed.append(UUID(str(crew_id)))
            except (ValueError, TypeError):
                continue
        if not parsed:
            return []

        query = select(self.model).where(self.model.id.in_(parsed))
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def find_by_group(self, group_ids: List[str]) -> List[Crew]:
        """
        Find all crews for the given group IDs.

        Args:
            group_ids: List of group IDs to filter by

        Returns:
            List of crews for the specified groups
        """
        if not group_ids:
            return []

        query = select(self.model).where(self.model.group_id.in_(group_ids))
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def get_by_group(self, id: UUID, group_ids: List[str]) -> Optional[Crew]:
        """
        Get a crew by ID, ensuring it belongs to one of the specified groups.

        Args:
            id: ID of the crew to get
            group_ids: List of group IDs to filter by

        Returns:
            Crew if found and belongs to group, else None
        """
        if not group_ids:
            return None

        query = select(self.model).where(
            self.model.id == id, self.model.group_id.in_(group_ids)
        )
        result = await self.session.execute(query)
        return result.scalars().first()

    async def delete_by_group(self, id: UUID, group_ids: List[str]) -> bool:
        """
        Delete a crew by ID, ensuring it belongs to one of the specified groups.

        Args:
            id: ID of the crew to delete
            group_ids: List of group IDs to filter by

        Returns:
            True if crew was deleted, False if not found or doesn't belong to group
        """
        if not group_ids:
            return False

        # First check if the crew exists and belongs to the group
        crew = await self.get_by_group(id, group_ids)
        if not crew:
            return False

        # Delete the crew and flush to ensure SQL is issued (autoflush=False)
        await self.session.delete(crew)
        await self.session.flush()
        return True

    async def delete_all_by_group(self, group_ids: List[str]) -> None:
        """
        Delete all crews for the given group IDs.

        Args:
            group_ids: List of group IDs to filter by
        """
        if not group_ids:
            return

        query = delete(self.model).where(self.model.group_id.in_(group_ids))
        await self.session.execute(query)
        await self.session.flush()

    async def delete_all(self) -> None:
        """
        Delete all crews.

        Returns:
            None
        """
        await self.session.execute(delete(self.model))
