"""Model and result stand-ins for the HITL repository tests."""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import List, Optional

from src.models.hitl_approval import HITLApprovalStatus


@dataclass(eq=False)
class MockHITLApproval:
    """Mock HITL approval model for testing (identity equality, like an ORM row)."""

    id: int = 1
    execution_id: str = "exec-123"
    flow_id: str = "flow-456"
    gate_node_id: str = "gate-1"
    crew_sequence: int = 1
    status: str = HITLApprovalStatus.PENDING
    gate_config: Optional[dict] = None
    previous_crew_name: Optional[str] = "Research Crew"
    previous_crew_output: Optional[str] = "Research results..."
    flow_state_snapshot: Optional[dict] = None
    responded_by: Optional[str] = None
    responded_at: Optional[datetime] = None
    approval_comment: Optional[str] = None
    rejection_reason: Optional[str] = None
    rejection_action: Optional[str] = None
    expires_at: Optional[datetime] = None
    webhook_sent: bool = False
    webhook_sent_at: Optional[datetime] = None
    webhook_response: Optional[dict] = None
    created_at: Optional[datetime] = None
    group_id: str = "test-group"

    def __post_init__(self) -> None:
        self.gate_config = self.gate_config or {
            "message": "Review required",
            "timeout_seconds": 3600,
        }
        self.flow_state_snapshot = self.flow_state_snapshot or {}
        self.created_at = self.created_at or datetime.now(timezone.utc)


@dataclass(eq=False)
class MockHITLWebhook:
    """Mock HITL webhook model for testing (identity equality, like an ORM row)."""

    id: int = 1
    group_id: str = "test-group"
    flow_id: Optional[str] = None  # None means global (all flows in group)
    name: str = "Test Webhook"
    url: str = "https://example.com/webhook"
    enabled: bool = True
    events: Optional[List[str]] = None
    headers: Optional[dict] = None
    secret: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    def __post_init__(self) -> None:
        self.events = self.events or ["gate_reached"]
        self.headers = self.headers or {}
        self.created_at = self.created_at or datetime.now(timezone.utc)
        self.updated_at = self.updated_at or datetime.now(timezone.utc)


class MockScalars:
    """Mock SQLAlchemy scalars result."""

    def __init__(self, results):
        self.results = results

    def first(self):
        return self.results[0] if self.results else None

    def all(self):
        return self.results


class MockResult:
    """Mock SQLAlchemy result object."""

    def __init__(self, results):
        self._scalars = MockScalars(results)

    def scalars(self):
        return self._scalars

    def scalar(self):
        """Return scalar value for count queries."""
        return self.results[0] if hasattr(self, "results") and self.results else 0


class MockCountResult:
    """Mock SQLAlchemy result for count queries."""

    def __init__(self, count: int):
        self._count = count

    def scalar(self):
        return self._count


class MockDeleteResult:
    """Mock SQLAlchemy delete result."""

    def __init__(self, rowcount: int):
        self.rowcount = rowcount
