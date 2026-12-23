"""
Service for generating execution names.

This module provides business logic for generating descriptive names
for executions based on agents and tasks configuration.
"""

import logging
import traceback
from typing import TYPE_CHECKING, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from src.schemas.execution import (
    CrewConfig,
    ExecutionNameGenerationRequest,
    ExecutionNameGenerationResponse,
)
from src.services.execution.logs.llm_log_service import LLMLogService
from src.services.llm.manager import LLMManager

if TYPE_CHECKING:
    from src.services.catalog.templates import TemplateService
    from src.utils.user_context import GroupContext

# Configure logging
logger = logging.getLogger(__name__)


async def run_name_model(
    config: CrewConfig, session: Optional[AsyncSession], group_id: Optional[str]
) -> Optional[str]:
    """The model to name a run with: the run's, the first agent's, or the workspace's.

    A published crew has no top-level model — each agent carries its own
    ``llm`` — and naming with a made-up placeholder id failed with "Model
    configuration not found". None is a valid answer: the naming call then
    falls back to a timestamp name.
    """
    if config.model:
        return config.model
    agents = config.agents_yaml if isinstance(config.agents_yaml, dict) else {}
    for agent in agents.values():
        llm = agent.get("llm") if isinstance(agent, dict) else None
        if isinstance(llm, str) and llm:
            return llm
    if not group_id or session is None:
        return None
    try:
        from src.services.decisions.model_selection import workspace_default

        return await workspace_default(session, group_id)
    except Exception as exc:  # noqa: BLE001 — naming is never worth failing a run
        logger.debug("No workspace default model for run naming: %s", exc)
        return None


class ExecutionNameService:
    """Service for execution name generation operations."""

    def __init__(
        self,
        log_service: Optional[LLMLogService],
        template_service: Optional["TemplateService"],
        session: Optional[AsyncSession] = None,
    ) -> None:
        """
        Initialize the service.

        Args:
            log_service: Service for logging LLM interactions (None when no
                session was injected — a standalone one is opened per call).
            template_service: Service for template operations (same nullability).
            session: The injected DB session, or None.
        """
        self.log_service = log_service
        self.template_service = template_service
        self._session = session

    @classmethod
    def create(cls, session: Optional[AsyncSession]) -> "ExecutionNameService":
        """
        Factory method to create a properly configured instance of the service.

        This method abstracts the creation of dependencies while maintaining
        proper separation of concerns.

        Args:
            session: Database session for repository operations, or None. The chat
                auto-execute path constructs the whole execution stack with
                ``session=None`` (it runs detached, off an asyncio task, and each
                layer opens its OWN ``routed_scoped_session()``). When None is
                passed here we defer dependency creation and open a standalone
                session per DB call — so the template read and LLM-interaction log
                never run on a ``None`` session ("'NoneType' has no attribute
                'execute'/'add'").

        Returns:
            An instance of ExecutionNameService with all required dependencies
        """
        from src.services.catalog.templates import TemplateService

        if session is None:
            return cls(log_service=None, template_service=None, session=None)
        log_service = LLMLogService.create(session)
        template_service = TemplateService(session)
        return cls(
            log_service=log_service, template_service=template_service, session=session
        )

    async def _get_name_template(
        self, group_context: Optional["GroupContext"] = None
    ) -> str:
        """Fetch the ``generate_job_name`` template — the workspace's own when it
        has one — opening a standalone session when none was injected (so the
        read never hits a ``None`` session)."""
        if self.template_service is not None:
            return await self.template_service.get_template_content(
                "generate_job_name", group_context=group_context
            )
        from src.db.session import routed_scoped_session
        from src.services.catalog.templates import TemplateService

        async with routed_scoped_session() as session:
            return await TemplateService(session).get_template_content(
                "generate_job_name", group_context=group_context
            )

    async def _log_llm_interaction(
        self, endpoint: str, prompt: str, response: str, model: str
    ) -> None:
        """
        Log LLM interaction using the log service.

        Args:
            endpoint: API endpoint that was called
            prompt: Input prompt text
            response: Response from the LLM
            model: Model used for generation
        """
        try:
            if self.log_service is not None:
                await self.log_service.create_log(
                    endpoint=endpoint,
                    prompt=prompt,
                    response=response,
                    model=model,
                    status="success",
                )
            else:
                # No injected session: open a standalone one and COMMIT (the
                # repository only flushes — a request would normally commit at end).
                from src.db.session import routed_scoped_session

                async with routed_scoped_session() as session:
                    await LLMLogService.create(session).create_log(
                        endpoint=endpoint,
                        prompt=prompt,
                        response=response,
                        model=model,
                        status="success",
                    )
                    await session.commit()
            logger.info(f"Logged {endpoint} interaction to database")
        except Exception as e:
            logger.error(f"Failed to log LLM interaction: {str(e)}")
            # CRITICAL: Rollback the session so subsequent operations (e.g.
            # create_execution) are not blocked by PendingRollbackError.
            try:
                if self.log_service is not None:
                    await self.log_service.repository.session.rollback()
            except Exception as rollback_err:
                logger.warning(
                    "Session rollback after failed LLM log did not complete: %s",
                    rollback_err,
                )

    async def generate_execution_name(
        self,
        request: ExecutionNameGenerationRequest,
        group_context: Optional["GroupContext"] = None,
    ) -> ExecutionNameGenerationResponse:
        """
        Generate a descriptive name for an execution based on agents and tasks configuration.

        Args:
            request: Request containing agents and tasks configuration
            group_context: The workspace; its own ``generate_job_name`` wins

        Returns:
            Response containing the generated name
        """
        if not request.model:
            # Expected for a headless flow run that names no model: not a
            # failure, so no ERROR and no traceback, and no template read.
            logger.info("No model for the execution name; naming it by timestamp")
            return _timestamp_name()
        try:
            # Get the template for name generation (opens its own session when none
            # was injected — the chat auto-execute path builds this service with
            # session=None). This template already includes instructions to only
            # return the name without explanations.
            system_message = await self._get_name_template(group_context)

            # Fallback if template is not found (shouldn't happen if seeds are run)
            if not system_message:
                system_message = """Generate a concise, descriptive name (2-4 words) for an AI job run based on the agents and tasks involved.
Only return the name, no explanations or additional text."""
                logger.warning("generate_job_name template not found, using fallback")

            # Prepare the prompt with ONLY agent roles and task names: a 2-4
            # word name needs no backstories, goals, or tool configs. Sending
            # the full agents_yaml/tasks_yaml cost ~1.5-2.5k prompt tokens for
            # ~7 output tokens (a 200-350:1 ratio) on EVERY execution start.
            agent_roles = [
                str(cfg.get("role") or cfg.get("name") or key)
                for key, cfg in (request.agents_yaml or {}).items()
            ]
            task_names = [
                str(cfg.get("name") or (cfg.get("description") or key)[:80])
                for key, cfg in (request.tasks_yaml or {}).items()
            ]
            prompt = f"""Agents: {", ".join(agent_roles)}
Tasks: {", ".join(task_names)}"""

            # Prepare messages for LLM
            messages = [
                {"role": "system", "content": system_message},
                {"role": "user", "content": prompt},
            ]

            # Generate completion via unified LLMManager.completion()
            # Note: Some models (like Gemini) may use reasoning_tokens internally before generating output.
            # We set max_tokens=100 to safely accommodate both reasoning and completion tokens,
            # ensuring we can generate a full 2-4 word name without hitting token limits.
            # For models without reasoning tokens, we'll truncate to ensure concise names.
            from src.utils.telemetry import KasalProduct, get_user_agent_header

            model = request.model
            name = await LLMManager.completion(
                messages=messages,
                model=model,
                temperature=0.7,
                max_tokens=100,
                extra_headers=get_user_agent_header(KasalProduct.NAME_GENERATION),
            )

            # Clean the name
            name = name.strip().replace('"', "").replace("'", "")

            # Ensure the name is concise: truncate to first 4 words (2-4 word requirement)
            words = name.split()
            if len(words) > 4:
                name = " ".join(words[:4])
                logger.info(f"Truncated name to 4 words: '{name}'")

            # Log the interaction
            try:
                await self._log_llm_interaction(
                    endpoint="generate-execution-name",
                    prompt=f"System: {system_message}\nUser: {prompt}",
                    response=name,
                    model=model,
                )
            except Exception as e:
                # Just log the error, don't fail the request
                logger.error(f"Failed to log interaction: {str(e)}")

            return ExecutionNameGenerationResponse(name=name)

        except Exception as e:
            logger.error(f"Error generating execution name: {str(e)}")
            logger.error(f"Traceback: {traceback.format_exc()}")
            return _timestamp_name()


def _timestamp_name() -> ExecutionNameGenerationResponse:
    """The default name when no model names the run: ``Execution-<timestamp>``."""
    from datetime import datetime

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return ExecutionNameGenerationResponse(name=f"Execution-{timestamp}")
