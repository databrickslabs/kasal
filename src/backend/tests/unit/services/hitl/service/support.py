"""Stand-in approval and execution-history rows for the HITLService suites."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from src.models.hitl_approval import HITLApprovalStatus, HITLTimeoutAction


@dataclass(eq=False)
class MockHITLApproval:
    """Stand-in HITLApproval row: the columns the service reads, with test defaults.

    ``eq=False`` keeps identity equality (and hashing), as for an ORM row.
    """

    id: int = 1
    execution_id: str = "exec-123"
    flow_id: str = "flow-456"
    gate_node_id: str = "gate-1"
    crew_sequence: int = 1
    status: str = HITLApprovalStatus.PENDING
    gate_config: dict | None = None
    previous_crew_name: str = "Research Crew"
    previous_crew_output: str = "Research output text"
    flow_state_snapshot: dict | None = None
    responded_by: str | None = None
    responded_at: datetime | None = None
    approval_comment: str | None = None
    rejection_reason: str | None = None
    rejection_action: str | None = None
    expires_at: datetime | None = None
    group_id: str = "group-123"
    created_at: datetime | None = None
    is_expired: bool = False
    allowed_approvers: list | None = None

    def __post_init__(self) -> None:
        self.gate_config = self.gate_config or {
            "message": "Review output before proceeding",
            "timeout_seconds": 3600,
            "timeout_action": "auto_reject",
            "allowed_approvers": self.allowed_approvers,
        }
        self.flow_state_snapshot = self.flow_state_snapshot or {}
        self.expires_at = self.expires_at or (
            datetime.now(timezone.utc) + timedelta(hours=1)
        )
        self.created_at = self.created_at or datetime.now(timezone.utc)

    @property
    def timeout_action(self) -> str:
        """Get the configured timeout action."""
        return self.gate_config.get("timeout_action", HITLTimeoutAction.AUTO_REJECT)

    def can_be_approved_by(self, user_email: str) -> bool:
        """Check if user can approve this gate."""
        if not self.allowed_approvers:
            return True
        return user_email.lower() in [email.lower() for email in self.allowed_approvers]


@dataclass(eq=False)
class MockExecutionHistory:
    """Stand-in ExecutionHistory row for the relaunch and status paths."""

    id: int = 1
    job_id: str = "exec-123"
    status: str = "running"
    flow_id: str = "flow-456"
    flow_uuid: str = "flow-uuid-789"
    inputs: dict | None = None
    error: str | None = None

    def __post_init__(self) -> None:
        self.inputs = self.inputs or {
            "flow_id": "flow-456",
            "nodes": [{"id": "node-1"}],
            "edges": [{"source": "node-1", "target": "node-2"}],
        }
