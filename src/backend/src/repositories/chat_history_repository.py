from typing import Any, List, Optional, cast

from sqlalchemy import ColumnElement, and_, delete, desc, func, not_, select
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.chat_history import ChatHistory
from src.repositories.base_repository import BaseRepository


class ChatHistoryRepository(BaseRepository[ChatHistory]):
    """
    Repository for ChatHistory model with group-aware operations.
    Follows Kasal's patterns for multi-group data isolation.
    """

    async def session_has_other_owner(
        self, session_id: str, user_id: str, group_id: str
    ) -> bool:
        """Legacy message-only sessions must not be claimable by another user."""
        from sqlalchemy import or_, select

        result = await self.session.execute(
            select(ChatHistory.id)
            .where(
                ChatHistory.session_id == session_id,
                or_(
                    ChatHistory.user_id != user_id,
                    ChatHistory.group_id != group_id,
                    ChatHistory.group_id.is_(None),
                ),
            )
            .limit(1)
        )
        return result.first() is not None

    def __init__(self, session: AsyncSession):
        super().__init__(ChatHistory, session)

    async def save(self) -> None:
        """Flush pending attribute changes on already-tracked messages."""
        await self.session.flush()

    async def get_by_session_and_group(
        self, session_id: str, group_ids: List[str], page: int = 0, per_page: int = 50
    ) -> List[ChatHistory]:
        """
        Get chat messages by session ID with group filtering and pagination.

        Args:
            session_id: Chat session identifier
            group_ids: List of allowed group IDs for filtering
            page: Page number (0-based)
            per_page: Number of messages per page

        Returns:
            List of ChatHistory messages ordered by timestamp
        """
        if not group_ids:
            return []

        try:
            # The id breaks timestamp ties, so OFFSET pages are stable: a client
            # walking every page neither skips nor repeats a row.
            query = (
                select(self.model)
                .where(
                    and_(
                        self.model.session_id == session_id,
                        self.model.group_id.in_(group_ids),
                    )
                )
                .order_by(self.model.timestamp.asc(), self.model.id.asc())
            )

            # Apply pagination
            query = query.offset(page * per_page).limit(per_page)

            result = await self.session.execute(query)
            return list(result.scalars().all())
        except Exception:
            await self.session.rollback()
            raise

    async def get_recent_by_session_and_group(
        self,
        session_id: str,
        group_ids: List[str],
        limit: int = 120,
        exclude_content_prefix: Optional[str] = None,
    ) -> List[ChatHistory]:
        """Get the MOST RECENT ``limit`` messages for a session, oldest→newest.

        ``get_by_session_and_group(page=0)`` returns the OLDEST page (ascending +
        offset 0), which silently drops recent turns once a session exceeds
        ``per_page`` — wrong for cross-turn recall, where we need the latest
        window. This selects the newest ``limit`` rows (descending) and reverses
        them back to chronological order so callers can read top→bottom.

        Args:
            session_id: Chat session identifier.
            group_ids: Allowed group IDs (tenant isolation).
            limit: Max messages to return (the most recent ones).

            exclude_content_prefix: Leave out rows whose content starts with
                this — the chat persists its activity cards as ``[ui-card]``
                assistant rows, dozens per run, and a window sized in rows was
                filled by them before it reached the previous real exchange.

        Returns:
            Up to ``limit`` ChatHistory rows, ordered oldest→newest.
        """
        if not group_ids:
            return []

        try:
            query = (
                select(self.model)
                .where(
                    and_(
                        self.model.session_id == session_id,
                        self.model.group_id.in_(group_ids),
                    )
                )
                .order_by(self.model.timestamp.desc())
                .limit(limit)
            )
            if exclude_content_prefix:
                query = query.where(
                    not_(self.model.content.like(f"{exclude_content_prefix}%"))
                )
            result = await self.session.execute(query)
            rows = list(result.scalars().all())
            rows.reverse()  # newest-first query → chronological for the caller
            return rows
        except Exception:
            await self.session.rollback()
            raise

    async def get_sessions_by_group(
        self,
        group_ids: List[str],
        user_id: Optional[str] = None,
        page: int = 0,
        per_page: int = 20,
    ) -> List[dict]:
        """
        Get distinct chat sessions for a group with optional user filtering.

        Args:
            group_ids: List of allowed group IDs for filtering
            user_id: Optional user ID to filter by
            page: Page number (0-based)
            per_page: Number of sessions per page

        Returns:
            List of session info with latest message timestamp
        """
        if not group_ids:
            return []

        try:
            # Build base query conditions
            conditions: List[ColumnElement[bool]] = [self.model.group_id.in_(group_ids)]
            if user_id:
                conditions.append(self.model.user_id == user_id)

            # Get distinct session_ids with latest timestamp and message count
            subquery = (
                select(
                    self.model.session_id,
                    self.model.user_id,
                    func.max(self.model.timestamp).label("latest_timestamp"),
                    func.count(self.model.id).label("message_count"),
                )
                .where(and_(*conditions))
                .group_by(self.model.session_id, self.model.user_id)
                .order_by(desc("latest_timestamp"))
                .offset(page * per_page)
                .limit(per_page)
                .subquery()
            )

            # Execute query
            result = await self.session.execute(select(subquery))
            rows = result.fetchall()

            return [
                {
                    "session_id": row.session_id,
                    "user_id": row.user_id,
                    "latest_timestamp": row.latest_timestamp,
                    "message_count": row.message_count,
                }
                for row in rows
            ]
        except Exception:
            await self.session.rollback()
            raise

    async def get_user_sessions(
        self, user_id: str, group_ids: List[str], page: int = 0, per_page: int = 20
    ) -> list:
        """
        Get recent chat sessions for a specific user with group filtering.

        Args:
            user_id: User identifier
            group_ids: List of allowed group IDs for filtering
            page: Page number (0-based)
            per_page: Number of sessions per page

        Returns:
            List of latest-message rows (one per session). Slim projection:
            everything EXCEPT ``generation_result`` — assistant messages carry
            crew plans / A2UI result payloads in that JSON column, and a
            20-session sidebar listing was shipping megabytes of it just to
            render one-line titles. Rows validate into ChatHistoryResponse
            (generation_result defaults to None).
        """
        if not group_ids:
            return []

        try:
            # Get the latest message from each session for this user
            subquery = (
                select(
                    self.model.session_id,
                    func.max(self.model.timestamp).label("max_timestamp"),
                )
                .where(
                    and_(
                        self.model.user_id == user_id,
                        self.model.group_id.in_(group_ids),
                    )
                )
                .group_by(self.model.session_id)
                .subquery()
            )

            # Join back for the message details the listing needs (no blobs)
            query = (
                select(
                    self.model.id,
                    self.model.session_id,
                    self.model.user_id,
                    self.model.message_type,
                    self.model.content,
                    self.model.intent,
                    self.model.confidence,
                    self.model.timestamp,
                    self.model.group_id,
                    self.model.group_email,
                )
                .join(
                    subquery,
                    and_(
                        self.model.session_id == subquery.c.session_id,
                        self.model.timestamp == subquery.c.max_timestamp,
                    ),
                )
                .order_by(desc(subquery.c.max_timestamp))
            )

            # Apply pagination
            query = query.offset(page * per_page).limit(per_page)

            result = await self.session.execute(query)
            return list(result.all())
        except Exception:
            await self.session.rollback()
            raise

    async def delete_session(self, session_id: str, group_ids: List[str]) -> bool:
        """
        Delete all messages in a chat session with group filtering.

        Args:
            session_id: Chat session identifier
            group_ids: List of allowed group IDs for filtering

        Returns:
            True if messages were deleted, False if none found
        """
        if not group_ids:
            return False

        try:
            # Bulk delete in one statement. The previous implementation loaded a
            # page of messages (default 50) and deleted them one by one, which
            # silently orphaned the rest of sessions longer than one page.
            stmt = delete(self.model).where(
                and_(
                    self.model.session_id == session_id,
                    self.model.group_id.in_(group_ids),
                )
            )
            result = await self.session.execute(stmt)
            await self.session.flush()
            return (cast("CursorResult[Any]", result).rowcount or 0) > 0
        except Exception:
            await self.session.rollback()
            raise

    async def count_messages_by_session(
        self, session_id: str, group_ids: List[str]
    ) -> int:
        """
        Count total messages in a session with group filtering.

        Args:
            session_id: Chat session identifier
            group_ids: List of allowed group IDs for filtering

        Returns:
            Total number of messages in the session
        """
        if not group_ids:
            return 0

        try:
            query = (
                select(func.count())
                .select_from(self.model)
                .where(
                    and_(
                        self.model.session_id == session_id,
                        self.model.group_id.in_(group_ids),
                    )
                )
            )

            result = await self.session.execute(query)
            return result.scalar() or 0
        except Exception:
            await self.session.rollback()
            raise

    async def get_by_id_and_group(
        self, message_id: str, group_ids: List[str]
    ) -> Optional[ChatHistory]:
        """Fetch a single message by id, restricted to the caller's groups."""
        if not group_ids:
            return None
        stmt = select(ChatHistory).where(
            ChatHistory.id == message_id,
            ChatHistory.group_id.in_(group_ids),
        )
        result = await self.session.execute(stmt)
        return result.scalars().first()
