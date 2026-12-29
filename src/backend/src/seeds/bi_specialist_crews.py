"""
BI Specialist Workspace Seeder

Pre-seeds a "bi-specialist" group (workspace) with a complete set of
boilerplate crew templates for the Power BI → Databricks migration pipeline.

The seeded crews cover the full E2E flow:
  1. Pipeline Config Generator       (tool 90)
  2. UC Metric View Generator        (tool 86)
  3. UCMV Quality Validator          (tool 91)
  4. Metric View Deployer            (tool 88)
  5. Report References               (tool 78)
  6. PBI Visual-UCMV Mapper          (tool 94)
  7. Databricks Dashboard Creator    (tool 95)
  8. UCMV Genie Space Config Gen.    (tool 93)
  9. Genie Space Generator           (tool 92)

Plus the E2E flow that wires them all together.

And one STANDALONE crew, outside that flow:
 10. UCMV Re-evaluation              (tool 97) — looks BACKWARDS at already-converted
     models and re-tries only the measures that failed then, using today's improved
     transpiler. Run manually or on a schedule after shipping transpiler improvements.
     Read-only: it proposes re-transpilation candidates, never modifies metric views.
 11. UCMV Drift Monitor              (tool 98) — compares DEPLOYED metric views with
     the CURRENT Power BI model and proposes a patch that only adds new / updates
     changed measures on top of the verified YAML. Read-only.

Credential/input placeholders are left empty so the user only needs to fill in
their workspace_id, client_id, client_secret, catalog, schema, warehouse_id etc.
All tool logic and agent configurations are ready to run.
"""

import logging
import uuid
from typing import Dict, List

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.session import async_session_factory
from src.models.agent import Agent
from src.models.crew import Crew
from src.models.group import Group
from src.models.group_tool import GroupTool
from src.models.task import Task
from src.seeds.bi_specialist_conversion_crews import DEPLOYER_AGENT as DEPLOYER_AGENT
from src.seeds.bi_specialist_conversion_crews import (
    DEPLOYER_AGENT_ID as DEPLOYER_AGENT_ID,
)
from src.seeds.bi_specialist_conversion_crews import DEPLOYER_CREW as DEPLOYER_CREW
from src.seeds.bi_specialist_conversion_crews import (
    DEPLOYER_CREW_ID as DEPLOYER_CREW_ID,
)
from src.seeds.bi_specialist_conversion_crews import DEPLOYER_TASK as DEPLOYER_TASK
from src.seeds.bi_specialist_conversion_crews import (
    DEPLOYER_TASK_ID as DEPLOYER_TASK_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    EXAMPLE_DOMAIN_CONTEXT as EXAMPLE_DOMAIN_CONTEXT,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_AGENT as PIPELINE_CONFIG_AGENT,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_AGENT_ID as PIPELINE_CONFIG_AGENT_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_CREW as PIPELINE_CONFIG_CREW,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_CREW_ID as PIPELINE_CONFIG_CREW_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_TASK as PIPELINE_CONFIG_TASK,
)
from src.seeds.bi_specialist_conversion_crews import (
    PIPELINE_CONFIG_TASK_ID as PIPELINE_CONFIG_TASK_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_GEN_AGENT as UCMV_GEN_AGENT
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_AGENT_ID as UCMV_GEN_AGENT_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_GEN_CREW as UCMV_GEN_CREW
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_CREW_ID as UCMV_GEN_CREW_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_AGENT as UCMV_GEN_RECON_AGENT,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_AGENT_ID as UCMV_GEN_RECON_AGENT_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_CREW as UCMV_GEN_RECON_CREW,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_CREW_ID as UCMV_GEN_RECON_CREW_ID,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_TASK as UCMV_GEN_RECON_TASK,
)
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_RECON_TASK_ID as UCMV_GEN_RECON_TASK_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_GEN_TASK as UCMV_GEN_TASK
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_GEN_TASK_ID as UCMV_GEN_TASK_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_VAL_AGENT as UCMV_VAL_AGENT
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_VAL_AGENT_ID as UCMV_VAL_AGENT_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_VAL_CREW as UCMV_VAL_CREW
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_VAL_CREW_ID as UCMV_VAL_CREW_ID,
)
from src.seeds.bi_specialist_conversion_crews import UCMV_VAL_TASK as UCMV_VAL_TASK
from src.seeds.bi_specialist_conversion_crews import (
    UCMV_VAL_TASK_ID as UCMV_VAL_TASK_ID,
)
from src.seeds.bi_specialist_finish_crews import FINISH_AGENT, FINISH_CREW, FINISH_TASK
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_DRIFT_AGENT as UCMV_DRIFT_AGENT,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_DRIFT_AGENT_ID as UCMV_DRIFT_AGENT_ID,
)
from src.seeds.bi_specialist_maintenance_crews import UCMV_DRIFT_CREW as UCMV_DRIFT_CREW
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_DRIFT_CREW_ID as UCMV_DRIFT_CREW_ID,
)
from src.seeds.bi_specialist_maintenance_crews import UCMV_DRIFT_TASK as UCMV_DRIFT_TASK
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_DRIFT_TASK_ID as UCMV_DRIFT_TASK_ID,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_AGENT as UCMV_REEVAL_AGENT,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_AGENT_ID as UCMV_REEVAL_AGENT_ID,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_CREW as UCMV_REEVAL_CREW,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_CREW_ID as UCMV_REEVAL_CREW_ID,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_TASK as UCMV_REEVAL_TASK,
)
from src.seeds.bi_specialist_maintenance_crews import (
    UCMV_REEVAL_TASK_ID as UCMV_REEVAL_TASK_ID,
)
from src.seeds.bi_specialist_output_crews import DASHBOARD_AGENT as DASHBOARD_AGENT
from src.seeds.bi_specialist_output_crews import (
    DASHBOARD_AGENT_ID as DASHBOARD_AGENT_ID,
)
from src.seeds.bi_specialist_output_crews import DASHBOARD_CREW as DASHBOARD_CREW
from src.seeds.bi_specialist_output_crews import DASHBOARD_CREW_ID as DASHBOARD_CREW_ID
from src.seeds.bi_specialist_output_crews import DASHBOARD_TASK as DASHBOARD_TASK
from src.seeds.bi_specialist_output_crews import DASHBOARD_TASK_ID as DASHBOARD_TASK_ID
from src.seeds.bi_specialist_output_crews import GENIE_CFG_AGENT as GENIE_CFG_AGENT
from src.seeds.bi_specialist_output_crews import (
    GENIE_CFG_AGENT_ID as GENIE_CFG_AGENT_ID,
)
from src.seeds.bi_specialist_output_crews import GENIE_CFG_CREW as GENIE_CFG_CREW
from src.seeds.bi_specialist_output_crews import GENIE_CFG_CREW_ID as GENIE_CFG_CREW_ID
from src.seeds.bi_specialist_output_crews import GENIE_CFG_TASK as GENIE_CFG_TASK
from src.seeds.bi_specialist_output_crews import GENIE_CFG_TASK_ID as GENIE_CFG_TASK_ID
from src.seeds.bi_specialist_output_crews import GENIE_GEN_AGENT as GENIE_GEN_AGENT
from src.seeds.bi_specialist_output_crews import (
    GENIE_GEN_AGENT_ID as GENIE_GEN_AGENT_ID,
)
from src.seeds.bi_specialist_output_crews import GENIE_GEN_CREW as GENIE_GEN_CREW
from src.seeds.bi_specialist_output_crews import GENIE_GEN_CREW_ID as GENIE_GEN_CREW_ID
from src.seeds.bi_specialist_output_crews import GENIE_GEN_TASK as GENIE_GEN_TASK
from src.seeds.bi_specialist_output_crews import GENIE_GEN_TASK_ID as GENIE_GEN_TASK_ID
from src.seeds.bi_specialist_report_crews import MAPPER_AGENT as MAPPER_AGENT
from src.seeds.bi_specialist_report_crews import MAPPER_AGENT_ID as MAPPER_AGENT_ID
from src.seeds.bi_specialist_report_crews import MAPPER_CREW as MAPPER_CREW
from src.seeds.bi_specialist_report_crews import MAPPER_CREW_ID as MAPPER_CREW_ID
from src.seeds.bi_specialist_report_crews import MAPPER_TASK as MAPPER_TASK
from src.seeds.bi_specialist_report_crews import MAPPER_TASK_ID as MAPPER_TASK_ID
from src.seeds.bi_specialist_report_crews import REFERENCES_AGENT as REFERENCES_AGENT
from src.seeds.bi_specialist_report_crews import (
    REFERENCES_AGENT_ID as REFERENCES_AGENT_ID,
)
from src.seeds.bi_specialist_report_crews import REFERENCES_CREW as REFERENCES_CREW
from src.seeds.bi_specialist_report_crews import (
    REFERENCES_CREW_ID as REFERENCES_CREW_ID,
)
from src.seeds.bi_specialist_report_crews import REFERENCES_TASK as REFERENCES_TASK
from src.seeds.bi_specialist_report_crews import (
    REFERENCES_TASK_ID as REFERENCES_TASK_ID,
)

# Tools required by the PBI migration pipeline — pre-enabled for bi-specialist.
# These become GroupTool rows (explicit (group_id, tool_id) eligibility), so a
# tool missing here is filtered out of the workspace's Tools list and the crew UI.
# 97 = UCMV Re-evaluation, 98 = UCMV Drift Monitor (the standalone crews below);
# 99 = Genie Space Sync, 100 = UCMV Source Layer Manager, 101 = UCMV Workbench.
BI_TOOLS = [78, 86, 88, 90, 91, 92, 93, 94, 95, 97, 98, 99, 100, 101]

logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# Group / Workspace
# ─────────────────────────────────────────────────────────────────────────────

BI_GROUP_ID = "bi-specialist"
BI_GROUP = {
    "id": BI_GROUP_ID,
    "name": "BI Specialist",
    "status": "active",
    "description": (
        "Pre-configured workspace for the Power BI → Databricks migration pipeline. "
        "Contains ready-to-run crew templates for UC Metric View generation, "
        "Genie Space deployment, and AI/BI Dashboard creation. "
        "Fill in your workspace credentials to get started."
    ),
    "auto_created": False,
    "created_by_email": "system@kasal.ai",
}


# ─────────────────────────────────────────────────────────────────────────────
# All crews (ordered for seeding)
# ─────────────────────────────────────────────────────────────────────────────

ALL_CREWS: List[Dict[str, dict]] = [
    {
        "crew": PIPELINE_CONFIG_CREW,
        "agent": PIPELINE_CONFIG_AGENT,
        "task": PIPELINE_CONFIG_TASK,
    },
    {"crew": UCMV_GEN_CREW, "agent": UCMV_GEN_AGENT, "task": UCMV_GEN_TASK},
    {
        "crew": UCMV_GEN_RECON_CREW,
        "agent": UCMV_GEN_RECON_AGENT,
        "task": UCMV_GEN_RECON_TASK,
    },
    {"crew": UCMV_VAL_CREW, "agent": UCMV_VAL_AGENT, "task": UCMV_VAL_TASK},
    {"crew": FINISH_CREW, "agent": FINISH_AGENT, "task": FINISH_TASK},
    {"crew": DEPLOYER_CREW, "agent": DEPLOYER_AGENT, "task": DEPLOYER_TASK},
    {"crew": REFERENCES_CREW, "agent": REFERENCES_AGENT, "task": REFERENCES_TASK},
    {"crew": MAPPER_CREW, "agent": MAPPER_AGENT, "task": MAPPER_TASK},
    {"crew": DASHBOARD_CREW, "agent": DASHBOARD_AGENT, "task": DASHBOARD_TASK},
    {"crew": GENIE_CFG_CREW, "agent": GENIE_CFG_AGENT, "task": GENIE_CFG_TASK},
    {"crew": GENIE_GEN_CREW, "agent": GENIE_GEN_AGENT, "task": GENIE_GEN_TASK},
    # Standalone (not part of the conversion flow) — run manually or on a schedule.
    {"crew": UCMV_REEVAL_CREW, "agent": UCMV_REEVAL_AGENT, "task": UCMV_REEVAL_TASK},
    {"crew": UCMV_DRIFT_CREW, "agent": UCMV_DRIFT_AGENT, "task": UCMV_DRIFT_TASK},
]

# ─────────────────────────────────────────────────────────────────────────────
# Seeder helpers
# ─────────────────────────────────────────────────────────────────────────────


async def _seed_group(session: AsyncSession) -> None:
    result = await session.execute(select(Group).where(Group.id == BI_GROUP_ID))
    if result.scalars().first():
        logger.info("Group '%s' already exists — skipping", BI_GROUP_ID)
        return
    group = Group(
        id=BI_GROUP["id"],
        name=BI_GROUP["name"],
        status=BI_GROUP["status"],
        description=BI_GROUP["description"],
        auto_created=BI_GROUP["auto_created"],
        created_by_email=BI_GROUP["created_by_email"],
    )
    session.add(group)
    logger.info("Created group: %s", BI_GROUP_ID)


async def _seed_agent(session: AsyncSession, data: dict) -> None:
    result = await session.execute(select(Agent).where(Agent.id == data["id"]))
    if result.scalars().first():
        return
    agent = Agent(
        id=data["id"],
        name=data["name"],
        role=data["role"],
        goal=data["goal"],
        backstory=data.get("backstory", ""),
        group_id=BI_GROUP_ID,
        llm=data.get("llm", "databricks-claude-sonnet-4-5"),
        tools=data.get("tools", []),
        skills=data.get("skills", []),
        tool_configs=data.get("tool_configs"),
        max_iter=data.get("max_iter", 25),
        max_rpm=data.get("max_rpm", 10),
        max_execution_time=data.get("max_execution_time", 300),
        verbose=data.get("verbose", True),
        allow_delegation=data.get("allow_delegation", False),
        cache=data.get("cache", True),
        memory=data.get("memory", True),
        embedder_config=data.get("embedder_config"),
        allow_code_execution=False,
        code_execution_mode="safe",
        max_retry_limit=data.get("max_retry_limit", 3),
        use_system_prompt=True,
        respect_context_window=True,
    )
    session.add(agent)


async def _seed_task(session: AsyncSession, data: dict) -> None:
    result = await session.execute(select(Task).where(Task.id == data["id"]))
    if result.scalars().first():
        return
    task = Task(
        id=data["id"],
        name=data["name"],
        description=data["description"],
        expected_output=data["expected_output"],
        agent_id=data.get("agent_id"),
        group_id=BI_GROUP_ID,
        tools=data.get("tools", []),
        tool_configs=data.get("tool_configs"),
        async_execution=data.get("async_execution", False),
        context=data.get("context", []),
        config=data.get("config", {}),
        human_input=data.get("config", {}).get("human_input", False),
        markdown=False,
    )
    session.add(task)


async def _seed_crew(session: AsyncSession, data: dict) -> None:
    crew_id = uuid.uuid5(uuid.NAMESPACE_DNS, data["id"])
    result = await session.execute(select(Crew).where(Crew.id == crew_id))
    existing = result.scalars().first()
    seed_nodes = data.get("nodes", [])
    seed_edges = data.get("edges", [])
    if existing:
        # Self-heal. This seeder is otherwise create-only, so a crew that first
        # landed with EMPTY canvas nodes (an older build before the nodes were
        # added here, or a save path that dropped them) would open blank on the
        # Agent Builder canvas forever — re-seeding never backfilled it. Fill the
        # nodes ONLY when the stored crew has none, so a crew the user has since
        # edited (and which therefore has nodes) is never clobbered.
        # Rename a crew still carrying an OLDER seeded name. Matching the exact
        # old name means a crew the user renamed themselves is left alone.
        if getattr(existing, "name", None) in data.get("previous_names", []):
            logger.info("Renamed crew: %r -> %r", existing.name, data["name"])
            existing.name = data["name"]
        if not existing.nodes and seed_nodes:
            existing.nodes = seed_nodes
            existing.edges = seed_edges
            if not existing.agent_ids:
                existing.agent_ids = data.get("agent_ids", [])
            if not existing.task_ids:
                existing.task_ids = data.get("task_ids", [])
            logger.info("Backfilled canvas nodes for existing crew: %s", data["name"])
        return
    crew = Crew(
        id=crew_id,
        name=data["name"],
        group_id=BI_GROUP_ID,
        agent_ids=data.get("agent_ids", []),
        task_ids=data.get("task_ids", []),
        nodes=seed_nodes,
        edges=seed_edges,
        process=data.get("process", "sequential"),
        reasoning=data.get("reasoning", False),
        memory=data.get("memory", True),
        verbose=data.get("verbose", True),
    )
    session.add(crew)
    logger.info("Created crew: %s", data["name"])


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────


async def seed() -> None:
    """Seed the bi-specialist workspace with PBI migration crew templates."""
    logger.info("🚀 Seeding bi-specialist workspace with PBI migration crews...")
    async with async_session_factory() as session:
        try:
            await _seed_group(session)
            for entry in ALL_CREWS:
                await _seed_agent(session, entry["agent"])
                await _seed_task(session, entry["task"])
                await _seed_crew(session, entry["crew"])
            # Enable required tools for the bi-specialist workspace
            from datetime import datetime as _dt

            from sqlalchemy import select as _select

            # One read for every required tool, not one per tool.
            existing_tool_ids = set(
                (
                    await session.execute(
                        _select(GroupTool.tool_id).where(
                            GroupTool.tool_id.in_(BI_TOOLS),
                            GroupTool.group_id == BI_GROUP_ID,
                        )
                    )
                ).scalars()
            )
            for _tool_id in BI_TOOLS:
                if _tool_id in existing_tool_ids:
                    continue
                session.add(
                    GroupTool(
                        tool_id=_tool_id,
                        group_id=BI_GROUP_ID,
                        enabled=True,
                        config={},
                        credentials_status="unknown",
                        created_at=_dt.utcnow(),
                        updated_at=_dt.utcnow(),
                    )
                )
                existing_tool_ids.add(_tool_id)

            await session.commit()
            logger.info(
                "✅ bi-specialist workspace seeded: %s crews + %s tools enabled",
                len(ALL_CREWS),
                len(BI_TOOLS),
            )
        except Exception as exc:
            await session.rollback()
            logger.error("❌ bi-specialist seeder failed: %s", exc)
            raise
