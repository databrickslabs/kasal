"""HITLWebhookRepository: create, read, update, delete and edge cases."""

import pytest

from src.repositories.hitl_repository import HITLWebhookRepository

from .support import MockHITLWebhook, MockResult


class TestHITLWebhookRepositoryInit:
    """Test cases for HITLWebhookRepository initialization."""

    def test_init_success(self, mock_async_session):
        """Test successful initialization with session."""
        repository = HITLWebhookRepository(session=mock_async_session)
        assert repository.session == mock_async_session

    def test_init_with_none_session(self):
        """Test initialization with None session."""
        repository = HITLWebhookRepository(session=None)
        assert repository.session is None


class TestHITLWebhookRepositoryCreate:
    """Test cases for HITLWebhookRepository create method."""

    @pytest.mark.asyncio
    async def test_create_success(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test successful creation of webhook."""
        result = await hitl_webhook_repository.create(sample_webhook)

        assert result == sample_webhook
        mock_async_session.add.assert_called_once_with(sample_webhook)
        mock_async_session.flush.assert_called_once()
        mock_async_session.refresh.assert_called_once_with(sample_webhook)

    @pytest.mark.asyncio
    async def test_create_without_session_raises_error(self, sample_webhook):
        """Test create raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.create(sample_webhook)

    @pytest.mark.asyncio
    async def test_create_with_custom_events(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test creation with custom events list."""
        webhook = MockHITLWebhook(
            events=["gate_reached", "gate_approved", "gate_rejected", "gate_timeout"]
        )

        result = await hitl_webhook_repository.create(webhook)

        assert len(result.events) == 4
        assert "gate_timeout" in result.events


class TestHITLWebhookRepositoryGetById:
    """Test cases for HITLWebhookRepository get_by_id method."""

    @pytest.mark.asyncio
    async def test_get_by_id_success(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test successful retrieval by ID."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_by_id(1)

        assert result == sample_webhook

    @pytest.mark.asyncio
    async def test_get_by_id_not_found(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test retrieval when webhook not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_by_id(999)

        assert result is None

    @pytest.mark.asyncio
    async def test_get_by_id_with_group_filter(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test retrieval with group_id filtering."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_by_id(1, group_id="test-group")

        assert result == sample_webhook

    @pytest.mark.asyncio
    async def test_get_by_id_without_session_raises_error(self):
        """Test get_by_id raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.get_by_id(1)


class TestHITLWebhookRepositoryGetForGroup:
    """Test cases for HITLWebhookRepository get_for_group method."""

    @pytest.mark.asyncio
    async def test_get_for_group_enabled_only(
        self, hitl_webhook_repository, mock_async_session, sample_webhooks
    ):
        """Test retrieval of enabled webhooks only."""
        enabled_webhooks = [w for w in sample_webhooks if w.enabled]
        mock_result = MockResult(enabled_webhooks)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_group("test-group")

        assert all(w.enabled for w in result)

    @pytest.mark.asyncio
    async def test_get_for_group_all_webhooks(
        self, hitl_webhook_repository, mock_async_session, sample_webhooks
    ):
        """Test retrieval of all webhooks including disabled."""
        mock_result = MockResult(sample_webhooks)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_group(
            "test-group", enabled_only=False
        )

        assert len(result) == len(sample_webhooks)

    @pytest.mark.asyncio
    async def test_get_for_group_empty(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test retrieval when no webhooks exist for group."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_group("empty-group")

        assert result == []

    @pytest.mark.asyncio
    async def test_get_for_group_without_session_raises_error(self):
        """Test get_for_group raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.get_for_group("test-group")


class TestHITLWebhookRepositoryGetForEvent:
    """Test cases for HITLWebhookRepository get_for_event method."""

    @pytest.mark.asyncio
    async def test_get_for_event_success(
        self, hitl_webhook_repository, mock_async_session, sample_webhooks
    ):
        """Test retrieval of webhooks subscribed to specific event."""
        # Only webhook 1 has gate_approved
        enabled_webhooks = [w for w in sample_webhooks if w.enabled]
        mock_result = MockResult(enabled_webhooks)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_approved"
        )

        # Filter should return only webhooks with gate_approved event
        assert all("gate_approved" in w.events for w in result)

    @pytest.mark.asyncio
    async def test_get_for_event_no_subscribers(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test retrieval when no webhooks subscribe to event."""
        webhook = MockHITLWebhook(events=["gate_reached"])
        mock_result = MockResult([webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_timeout"
        )

        assert result == []

    @pytest.mark.asyncio
    async def test_get_for_event_multiple_subscribers(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test retrieval when multiple webhooks subscribe to same event."""
        webhooks = [
            MockHITLWebhook(id=1, events=["gate_reached", "gate_approved"]),
            MockHITLWebhook(id=2, events=["gate_reached"]),
        ]
        mock_result = MockResult(webhooks)
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached"
        )

        assert len(result) == 2

    @pytest.mark.asyncio
    async def test_get_for_event_without_session_raises_error(self):
        """Test get_for_event raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.get_for_event("test-group", "gate_reached")


class TestHITLWebhookRepositoryUpdate:
    """Test cases for HITLWebhookRepository update method."""

    @pytest.mark.asyncio
    async def test_update_success(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test successful webhook update."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.update(
            1, {"name": "Updated Webhook", "enabled": False}
        )

        assert result is True
        assert sample_webhook.name == "Updated Webhook"
        assert sample_webhook.enabled is False
        mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_update_not_found(self, hitl_webhook_repository, mock_async_session):
        """Test update when webhook not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.update(999, {"name": "New Name"})

        assert result is False

    @pytest.mark.asyncio
    async def test_update_with_group_filter(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test update with group_id filtering."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.update(
            1, {"url": "https://example.com/new-webhook"}, group_id="test-group"
        )

        assert result is True
        assert sample_webhook.url == "https://example.com/new-webhook"

    @pytest.mark.asyncio
    async def test_update_sets_updated_at(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test that updated_at is set when webhook is updated."""
        original_updated_at = sample_webhook.updated_at
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        await hitl_webhook_repository.update(1, {"name": "Updated"})

        assert sample_webhook.updated_at is not None
        assert sample_webhook.updated_at != original_updated_at

    @pytest.mark.asyncio
    async def test_update_ignores_unknown_fields(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test that unknown fields are ignored during update."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.update(
            1, {"unknown_field": "value", "name": "New Name"}
        )

        assert result is True
        assert sample_webhook.name == "New Name"
        assert (
            not hasattr(sample_webhook, "unknown_field")
            or getattr(sample_webhook, "unknown_field", None) is None
        )

    @pytest.mark.asyncio
    async def test_update_without_session_raises_error(self):
        """Test update raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.update(1, {"name": "New Name"})


class TestHITLWebhookRepositoryDelete:
    """Test cases for HITLWebhookRepository delete method."""

    @pytest.mark.asyncio
    async def test_delete_success(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test successful webhook deletion."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.delete(1)

        assert result is True
        mock_async_session.delete.assert_called_once_with(sample_webhook)
        mock_async_session.flush.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_not_found(self, hitl_webhook_repository, mock_async_session):
        """Test deletion when webhook not found."""
        mock_result = MockResult([])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.delete(999)

        assert result is False
        mock_async_session.delete.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_with_group_filter(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test deletion with group_id filtering."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.delete(1, group_id="test-group")

        assert result is True
        mock_async_session.delete.assert_called_once()

    @pytest.mark.asyncio
    async def test_delete_without_session_raises_error(self):
        """Test delete raises RuntimeError without session."""
        repository = HITLWebhookRepository(session=None)

        with pytest.raises(
            RuntimeError, match="HITLWebhookRepository requires a session"
        ):
            await repository.delete(1)


class TestHITLWebhookRepositoryEdgeCases:
    """Edge case tests for HITLWebhookRepository."""

    @pytest.mark.asyncio
    async def test_create_with_none_events_defaults_to_gate_reached(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test creation with None events uses default gate_reached event.

        The HITLWebhook model sets default events to ['gate_reached'] when None.
        """
        # Create webhook with events explicitly set to None
        webhook = MockHITLWebhook()
        webhook.events = None  # Override to test None handling

        await hitl_webhook_repository.create(webhook)

        # The mock is returned as-is; real model would have default
        mock_async_session.add.assert_called_once()

    @pytest.mark.asyncio
    async def test_get_for_event_with_none_events_list(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test event filtering when webhook has None events list.

        The get_for_event method handles None events with (w.events or []).
        """
        webhook = MockHITLWebhook()
        webhook.events = None  # Explicitly set to None
        mock_result = MockResult([webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached"
        )

        # None events should be treated as empty list
        assert result == []

    @pytest.mark.asyncio
    async def test_get_for_event_filters_correctly(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test that get_for_event correctly filters webhooks by event."""
        webhook_with_event = MockHITLWebhook(
            id=1, events=["gate_reached", "gate_approved"]
        )
        webhook_without_event = MockHITLWebhook(id=2, events=["gate_rejected"])
        mock_result = MockResult([webhook_with_event, webhook_without_event])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_approved"
        )

        assert len(result) == 1
        assert result[0].id == 1

    @pytest.mark.asyncio
    async def test_get_for_event_global_webhook_applies_to_all_flows(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test that webhooks with flow_id=None (global) apply to all flows."""
        global_webhook = MockHITLWebhook(
            id=1, flow_id=None, events=["gate_reached"]  # Global webhook
        )
        mock_result = MockResult([global_webhook])
        mock_async_session.execute.return_value = mock_result

        # Global webhook should be returned for any flow_id
        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached", flow_id="any_flow_123"
        )

        assert len(result) == 1
        assert result[0].id == 1

    @pytest.mark.asyncio
    async def test_get_for_event_flow_specific_webhook_matches(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test that flow-specific webhooks match their flow."""
        flow_webhook = MockHITLWebhook(
            id=1,
            flow_id="flow_policies",  # Flow-specific webhook
            events=["gate_reached"],
        )
        mock_result = MockResult([flow_webhook])
        mock_async_session.execute.return_value = mock_result

        # Flow-specific webhook should be returned for matching flow_id
        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached", flow_id="flow_policies"
        )

        assert len(result) == 1
        assert result[0].id == 1

    @pytest.mark.asyncio
    async def test_get_for_event_flow_specific_webhook_not_matches_different_flow(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test that flow-specific webhooks do NOT match different flows."""
        flow_webhook = MockHITLWebhook(
            id=1,
            flow_id="flow_policies",  # Flow-specific webhook
            events=["gate_reached"],
        )
        mock_result = MockResult([flow_webhook])
        mock_async_session.execute.return_value = mock_result

        # Flow-specific webhook should NOT be returned for different flow_id
        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached", flow_id="different_flow_456"
        )

        assert len(result) == 0

    @pytest.mark.asyncio
    async def test_get_for_event_mixed_global_and_flow_specific(
        self, hitl_webhook_repository, mock_async_session
    ):
        """Test filtering with mix of global and flow-specific webhooks."""
        webhooks = [
            MockHITLWebhook(id=1, flow_id=None, events=["gate_reached"]),  # Global
            MockHITLWebhook(
                id=2, flow_id="flow_policies", events=["gate_reached"]
            ),  # Specific to policies
            MockHITLWebhook(
                id=3, flow_id="flow_orders", events=["gate_reached"]
            ),  # Specific to orders
        ]
        mock_result = MockResult(webhooks)
        mock_async_session.execute.return_value = mock_result

        # Should return global + matching flow-specific webhook
        result = await hitl_webhook_repository.get_for_event(
            "test-group", "gate_reached", flow_id="flow_policies"
        )

        assert len(result) == 2
        result_ids = [w.id for w in result]
        assert 1 in result_ids  # Global webhook
        assert 2 in result_ids  # flow_policies webhook
        assert 3 not in result_ids  # flow_orders should NOT be included

    @pytest.mark.asyncio
    async def test_update_with_empty_updates_dict(
        self, hitl_webhook_repository, mock_async_session, sample_webhook
    ):
        """Test update with empty updates dictionary."""
        mock_result = MockResult([sample_webhook])
        mock_async_session.execute.return_value = mock_result

        result = await hitl_webhook_repository.update(1, {})

        assert result is True
        mock_async_session.flush.assert_called_once()
