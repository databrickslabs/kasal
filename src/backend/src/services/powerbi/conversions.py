"""
Converter Service
Business logic for measure converter operations
Orchestrates conversion repositories and integrates with KPI conversion infrastructure
"""

import logging
import uuid
from typing import Dict, List, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.core.exceptions import (
    BadRequestError,
    ForbiddenError,
    NotFoundError,
    UnauthorizedError,
)
from src.models.conversion import (
    ConversionHistory,
    ConversionJob,
    SavedConverterConfiguration,
)
from src.repositories.conversion_repository import (
    ConversionHistoryRepository,
    ConversionJobRepository,
    SavedConverterConfigurationRepository,
)
from src.schemas.conversion import (  # History; Jobs; Saved Configs
    ConversionHistoryCreate,
    ConversionHistoryFilter,
    ConversionHistoryListResponse,
    ConversionHistoryResponse,
    ConversionHistoryUpdate,
    ConversionJobCreate,
    ConversionJobListResponse,
    ConversionJobResponse,
    ConversionJobStatusUpdate,
    ConversionJobUpdate,
    ConversionStatistics,
    SavedConfigurationCreate,
    SavedConfigurationFilter,
    SavedConfigurationListResponse,
    SavedConfigurationResponse,
    SavedConfigurationUpdate,
)
from src.utils.permissions import is_system_admin
from src.utils.user_context import GroupContext

logger = logging.getLogger(__name__)


class ConverterService:
    """
    Service for converter business logic.
    Orchestrates conversion operations, job management, and configuration storage.
    Integrates with existing KPI conversion infrastructure.
    """

    def __init__(
        self, session: AsyncSession, group_context: Optional[GroupContext] = None
    ) -> None:
        """
        Initialize service with session and group context.

        Args:
            session: Database session from FastAPI DI
            group_context: Optional group context for multi-tenant isolation
        """
        self.session = session
        self.group_context = group_context

        # Initialize repositories
        self.history_repo = ConversionHistoryRepository(session)
        self.job_repo = ConversionJobRepository(session)
        self.config_repo = SavedConverterConfigurationRepository(session)

    # ===== TENANT SCOPING =====
    #
    # Every by-id read and write is filtered by the caller's groups (audit H1):
    # history and config ids are sequential integers, so an unscoped lookup is
    # an enumerable cross-tenant read/tamper. No group context means no access.

    def _group_ids(self) -> List[str]:
        if not self.group_context or not self.group_context.group_ids:
            return []
        return [g for g in self.group_context.group_ids if g]

    def _primary_group_id(self) -> Optional[str]:
        return self.group_context.primary_group_id if self.group_context else None

    async def _get_history_or_404(self, history_id: int) -> ConversionHistory:
        history = await self.history_repo.get_for_groups(history_id, self._group_ids())
        if not history:
            raise NotFoundError(detail=f"Conversion history {history_id} not found")
        return history

    async def _get_job_or_404(self, job_id: str) -> ConversionJob:
        job = await self.job_repo.get_for_groups(job_id, self._group_ids())
        if not job:
            raise NotFoundError(detail=f"Conversion job {job_id} not found")
        return job

    async def _get_visible_config_or_404(
        self, config_id: int
    ) -> SavedConverterConfiguration:
        """A template, or a config in the caller's group that is public or theirs."""
        config = await self.config_repo.get_visible_to_groups(
            config_id, self._group_ids()
        )
        email = self.group_context.group_email if self.group_context else None
        visible = config is not None and (
            config.is_template
            or config.is_public
            or (email and config.created_by_email == email)
        )
        if config is None or not visible:
            raise NotFoundError(detail=f"Configuration {config_id} not found")
        return config

    async def _get_owned_config(
        self, config_id: int, action: str
    ) -> SavedConverterConfiguration:
        """The caller's own config (in one of their groups), for update/delete."""
        config = await self._get_visible_config_or_404(config_id)
        email = self.group_context.group_email if self.group_context else None
        if not email or config.created_by_email != email:
            raise ForbiddenError(
                detail=f"Not authorized to {action} this configuration"
            )
        if config.is_template:
            self._require_system_admin_for_template(action)
        return config

    def _require_system_admin_for_template(self, action: str) -> None:
        """A template is visible to EVERY tenant (audit N2): system admins only."""
        context = self.group_context
        if context is None or is_system_admin(context) is not True:
            raise ForbiddenError(
                detail=f"Only system administrators can {action} a template configuration"
            )

    # ===== CONVERSION HISTORY METHODS =====

    async def create_history(
        self, history_data: ConversionHistoryCreate
    ) -> ConversionHistoryResponse:
        """
        Create a new conversion history entry.

        Args:
            history_data: Conversion history data

        Returns:
            Created conversion history entry
        """
        # Add group context
        history_dict = history_data.model_dump()
        if self.group_context:
            history_dict["group_id"] = self.group_context.primary_group_id
            history_dict["created_by_email"] = self.group_context.group_email

        # Create history
        history = await self.history_repo.create(history_dict)
        return ConversionHistoryResponse.model_validate(history)

    async def get_history(self, history_id: int) -> ConversionHistoryResponse:
        """
        Get conversion history by ID.

        Args:
            history_id: History entry ID

        Returns:
            Conversion history entry

        Raises:
            NotFoundError: If not found
        """
        history = await self._get_history_or_404(history_id)
        return ConversionHistoryResponse.model_validate(history)

    async def update_history(
        self, history_id: int, update_data: ConversionHistoryUpdate
    ) -> ConversionHistoryResponse:
        """
        Update conversion history.

        Args:
            history_id: History entry ID
            update_data: Update data

        Returns:
            Updated conversion history

        Raises:
            NotFoundError: If not found
        """
        await self._get_history_or_404(history_id)

        updated = await self.history_repo.update(
            history_id, update_data.model_dump(exclude_unset=True)
        )
        return ConversionHistoryResponse.model_validate(updated)

    async def list_history(
        self, filter_params: Optional[ConversionHistoryFilter] = None
    ) -> ConversionHistoryListResponse:
        """
        List conversion history with filters.

        Args:
            filter_params: Optional filter parameters

        Returns:
            List of conversion history entries
        """
        filter_params = filter_params or ConversionHistoryFilter()

        group_id = self._primary_group_id()

        # Apply filters
        if not group_id:
            history_list = []  # no tenant, no rows (repos treat None as "all")
        elif filter_params.execution_id:
            history_list = await self.history_repo.find_by_execution_id(
                filter_params.execution_id, group_id=group_id
            )
        elif filter_params.source_format and filter_params.target_format:
            history_list = await self.history_repo.find_by_formats(
                filter_params.source_format,
                filter_params.target_format,
                group_id=group_id,
                limit=filter_params.limit,
            )
        elif filter_params.status == "success":
            history_list = await self.history_repo.find_successful(
                group_id=group_id, limit=filter_params.limit
            )
        elif filter_params.status == "failed":
            history_list = await self.history_repo.find_failed(
                group_id=group_id, limit=filter_params.limit
            )
        else:
            history_list = await self.history_repo.find_by_group(
                group_id=group_id,
                limit=filter_params.limit,
                offset=filter_params.offset,
            )

        rows = [ConversionHistoryResponse.model_validate(h) for h in history_list]
        if not filter_params.include_output_data:
            for row in rows:
                row.output_data = None
        return ConversionHistoryListResponse(
            history=rows,
            count=len(history_list),
            limit=filter_params.limit,
            offset=filter_params.offset,
        )

    async def get_latest_history_with_output(
        self,
        execution_id: str,
        target_format: Optional[str] = None,
        has_output: Optional[List[str]] = None,
        output_fields: Optional[List[str]] = None,
        include_input_data: bool = True,
        input_fields: Optional[List[str]] = None,
    ) -> Optional[ConversionHistoryResponse]:
        """
        Newest history row of a run that carries output, in one call.

        Args:
            execution_id: Execution whose rows are searched
            target_format: Optional target format filter
            has_output: Top-level output keys; the newest row where any is
                non-empty is returned. Omit to return the newest row.
            output_fields: Top-level output keys to return. Omit for all.
            include_input_data: False drops input_data from the row.
            input_fields: Top-level input_data keys to return. Omit for all.

        Returns:
            The row with output_data and input_data projected, or None
        """
        group_id = self._primary_group_id()
        if not group_id:
            return None  # no tenant, no rows (matches list_history)

        row = await self.history_repo.find_newest_with_output(
            execution_id,
            group_id=group_id,
            target_format=target_format,
            has_output=has_output,
        )
        if row is None:
            return None

        response = ConversionHistoryResponse.model_validate(row)
        if output_fields is not None and response.output_data is not None:
            wanted = set(output_fields)
            response.output_data = {
                key: value
                for key, value in response.output_data.items()
                if key in wanted
            }
        if not include_input_data:
            response.input_data = None
        elif input_fields is not None and isinstance(response.input_data, dict):
            wanted_inputs = set(input_fields)
            response.input_data = {
                key: value
                for key, value in response.input_data.items()
                if key in wanted_inputs
            }
        return response

    async def get_statistics(self, days: int = 30) -> ConversionStatistics:
        """
        Get conversion statistics.

        Args:
            days: Number of days to analyze

        Returns:
            Conversion statistics
        """
        group_id = self._primary_group_id()
        if not group_id:
            return ConversionStatistics(
                total_conversions=0,
                successful=0,
                failed=0,
                success_rate=0,
                average_execution_time_ms=0,
                popular_conversions=[],
                period_days=days,
            )
        stats = await self.history_repo.get_statistics(group_id=group_id, days=days)
        return ConversionStatistics(**stats)

    # ===== CONVERSION JOB METHODS =====

    async def create_job(self, job_data: ConversionJobCreate) -> ConversionJobResponse:
        """
        Create a new conversion job.

        Args:
            job_data: Job creation data

        Returns:
            Created conversion job
        """
        # Generate UUID for job
        job_id = str(uuid.uuid4())

        # Add group context
        job_dict = job_data.model_dump()
        job_dict["id"] = job_id
        job_dict["status"] = "pending"
        if self.group_context:
            job_dict["group_id"] = self.group_context.primary_group_id
            job_dict["created_by_email"] = self.group_context.group_email

        # Create job
        job = await self.job_repo.create(job_dict)
        return ConversionJobResponse.model_validate(job)

    async def get_job(self, job_id: str) -> ConversionJobResponse:
        """
        Get conversion job by ID.

        Args:
            job_id: Job UUID

        Returns:
            Conversion job

        Raises:
            NotFoundError: If not found
        """
        job = await self._get_job_or_404(job_id)
        return ConversionJobResponse.model_validate(job)

    async def update_job(
        self, job_id: str, update_data: ConversionJobUpdate
    ) -> ConversionJobResponse:
        """
        Update conversion job.

        Args:
            job_id: Job UUID
            update_data: Update data

        Returns:
            Updated conversion job

        Raises:
            NotFoundError: If not found
        """
        await self._get_job_or_404(job_id)

        updated = await self.job_repo.update(
            job_id, update_data.model_dump(exclude_unset=True)
        )
        return ConversionJobResponse.model_validate(updated)

    async def update_job_status(
        self, job_id: str, status_update: ConversionJobStatusUpdate
    ) -> ConversionJobResponse:
        """
        Update job status and progress.

        Args:
            job_id: Job UUID
            status_update: Status update data

        Returns:
            Updated conversion job

        Raises:
            NotFoundError: If not found
        """
        await self._get_job_or_404(job_id)
        updated = await self.job_repo.update_status(
            job_id,
            status=status_update.status,
            progress=status_update.progress,
            error_message=status_update.error_message,
        )

        if not updated:
            raise NotFoundError(
                detail=f"Conversion job {job_id} not found",
            )

        return ConversionJobResponse.model_validate(updated)

    async def list_jobs(
        self, status: Optional[str] = None, limit: int = 50
    ) -> ConversionJobListResponse:
        """
        List conversion jobs with optional status filter.

        Args:
            status: Optional status filter
            limit: Maximum number of results

        Returns:
            List of conversion jobs
        """
        group_id = self._primary_group_id()

        if not group_id:
            jobs = []  # no tenant, no rows (repos treat None as "all")
        elif status:
            jobs = await self.job_repo.find_by_status(
                status=status, group_id=group_id, limit=limit
            )
        else:
            # Get all active jobs by default
            jobs = await self.job_repo.find_active_jobs(group_id=group_id)

        return ConversionJobListResponse(
            jobs=[ConversionJobResponse.model_validate(j) for j in jobs],
            count=len(jobs),
        )

    async def cancel_job(self, job_id: str) -> ConversionJobResponse:
        """
        Cancel a pending or running job.

        Args:
            job_id: Job UUID

        Returns:
            Cancelled job

        Raises:
            BadRequestError: If not found or not cancellable
        """
        if not await self.job_repo.get_for_groups(job_id, self._group_ids()):
            raise BadRequestError(
                detail=f"Job {job_id} not found or cannot be cancelled",
            )
        cancelled = await self.job_repo.cancel_job(job_id)

        if not cancelled:
            raise BadRequestError(
                detail=f"Job {job_id} not found or cannot be cancelled",
            )

        return ConversionJobResponse.model_validate(cancelled)

    # ===== SAVED CONFIGURATION METHODS =====

    async def create_saved_config(
        self, config_data: SavedConfigurationCreate
    ) -> SavedConfigurationResponse:
        """
        Create a saved converter configuration.

        Args:
            config_data: Configuration data

        Returns:
            Created configuration

        Raises:
            UnauthorizedError: If user not authenticated
        """
        if not self.group_context or not self.group_context.group_email:
            raise UnauthorizedError(
                headers={},
                detail="Authentication required to save configurations",
            )

        if config_data.is_template:
            self._require_system_admin_for_template("create")

        # Add group context
        config_dict = config_data.model_dump()
        config_dict["group_id"] = self.group_context.primary_group_id
        config_dict["created_by_email"] = self.group_context.group_email

        # Create configuration
        config = await self.config_repo.create(config_dict)
        return SavedConfigurationResponse.model_validate(config)

    async def get_saved_config(self, config_id: int) -> SavedConfigurationResponse:
        """
        Get saved configuration by ID.

        Args:
            config_id: Configuration ID

        Returns:
            Saved configuration

        Raises:
            NotFoundError: If not found
        """
        config = await self._get_visible_config_or_404(config_id)
        return SavedConfigurationResponse.model_validate(config)

    async def update_saved_config(
        self, config_id: int, update_data: SavedConfigurationUpdate
    ) -> SavedConfigurationResponse:
        """
        Update saved configuration.

        Args:
            config_id: Configuration ID
            update_data: Update data

        Returns:
            Updated configuration

        Raises:
            NotFoundError: If not found
            ForbiddenError: If not authorized
        """
        await self._get_owned_config(config_id, "update")

        updated = await self.config_repo.update(
            config_id, update_data.model_dump(exclude_unset=True)
        )
        return SavedConfigurationResponse.model_validate(updated)

    async def delete_saved_config(self, config_id: int) -> Dict[str, str]:
        """
        Delete saved configuration.

        Args:
            config_id: Configuration ID

        Returns:
            Success message

        Raises:
            NotFoundError: If not found
            ForbiddenError: If not authorized
        """
        await self._get_owned_config(config_id, "delete")

        await self.config_repo.delete(config_id)
        return {"message": f"Configuration {config_id} deleted successfully"}

    async def list_saved_configs(
        self, filter_params: Optional[SavedConfigurationFilter] = None
    ) -> SavedConfigurationListResponse:
        """
        List saved configurations with filters.

        Args:
            filter_params: Optional filter parameters

        Returns:
            List of saved configurations
        """
        filter_params = filter_params or SavedConfigurationFilter()

        group_id = self._primary_group_id()
        user_email = self.group_context.group_email if self.group_context else None

        # Apply filters
        if filter_params.is_template:
            configs = await self.config_repo.find_templates()
        elif not group_id:
            configs = []  # no tenant, no rows (repos treat None as "all")
        elif filter_params.is_public:
            configs = await self.config_repo.find_public(group_id=group_id)
        elif filter_params.source_format and filter_params.target_format:
            configs = await self.config_repo.find_by_formats(
                source_format=filter_params.source_format,
                target_format=filter_params.target_format,
                group_id=group_id,
                user_email=user_email,
            )
        elif filter_params.search:
            configs = await self.config_repo.search_by_name(
                search_term=filter_params.search,
                group_id=group_id,
                user_email=user_email,
            )
        elif user_email:
            configs = await self.config_repo.find_by_user(
                created_by_email=user_email, group_id=group_id
            )
        else:
            # Return empty list if no user context
            configs = []

        # Apply limit
        configs = configs[: filter_params.limit]

        return SavedConfigurationListResponse(
            configurations=[
                SavedConfigurationResponse.model_validate(c) for c in configs
            ],
            count=len(configs),
        )

    async def use_saved_config(self, config_id: int) -> SavedConfigurationResponse:
        """
        Mark a configuration as used (increment use count).

        Args:
            config_id: Configuration ID

        Returns:
            Updated configuration

        Raises:
            NotFoundError: If not found
        """
        await self._get_visible_config_or_404(config_id)
        updated = await self.config_repo.increment_use_count(config_id)

        if not updated:
            raise NotFoundError(
                detail=f"Configuration {config_id} not found",
            )

        return SavedConfigurationResponse.model_validate(updated)

    # ===== TEMPLATE REVIEW (read-only) =====

    async def list_templates_created_by_non_admins(
        self,
    ) -> List[SavedConverterConfiguration]:
        """Template configs whose creator is not a system administrator.

        A template is visible to every tenant. Creating one has required a system
        admin since the N2 fix, but rows a workspace user created before it are
        still templates. This lists them for review; it changes nothing. See
        ``scripts/maintenance/list_unreviewed_powerbi_templates.py``.

        Callable by a system admin, or with no group context by an operator
        entry point (the maintenance script), which already has database access.
        """
        if (
            self.group_context is not None
            and is_system_admin(self.group_context) is not True
        ):
            raise ForbiddenError(
                detail="Only system administrators can review template configurations"
            )
        from src.services.groups.users import UserService

        admins = await UserService(self.session).get_system_admin_emails()
        templates = await self.config_repo.find_templates()
        return [
            config
            for config in templates
            if (config.created_by_email or "").strip().lower() not in admins
        ]
