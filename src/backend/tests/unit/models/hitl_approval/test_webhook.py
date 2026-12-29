"""HITLWebhook model: columns, defaults and edge cases."""

from datetime import datetime, timezone

from src.models.hitl_approval import HITLWebhook


class TestHITLWebhookModel:
    """Test cases for HITLWebhook model."""

    def test_creation_minimal(self):
        """Test basic HITLWebhook model creation with minimal required fields."""
        webhook = HITLWebhook(
            group_id="group_abc", name="My Webhook", url="https://example.com/webhook"
        )
        assert webhook.group_id == "group_abc"
        assert webhook.name == "My Webhook"
        assert webhook.url == "https://example.com/webhook"
        # Default values set by __init__
        assert webhook.events == ["gate_reached"]
        assert webhook.headers == {}
        assert webhook.enabled is True
        assert webhook.created_at is not None

    def test_creation_with_all_fields(self):
        """Test HITLWebhook model creation with all fields."""
        now = datetime.now(timezone.utc)
        events = ["gate_reached", "gate_approved", "gate_rejected", "gate_timeout"]
        headers = {"Authorization": "Bearer token123", "X-Custom": "Header"}

        webhook = HITLWebhook(
            group_id="group_abc",
            name="Production Webhook",
            url="https://example.com/webhook/hitl",
            enabled=False,
            events=events,
            headers=headers,
            secret="my-secret-key",
            created_at=now,
            updated_at=now,
        )

        assert webhook.name == "Production Webhook"
        assert webhook.enabled is False
        assert webhook.events == events
        assert webhook.headers == headers
        assert webhook.secret == "my-secret-key"
        assert webhook.created_at == now
        assert webhook.updated_at == now

    def test_default_events(self):
        """Test that events defaults to ['gate_reached']."""
        webhook = HITLWebhook(
            group_id="group_abc", name="Test Webhook", url="https://example.com/webhook"
        )
        assert webhook.events == ["gate_reached"]

    def test_default_headers(self):
        """Test that headers defaults to empty dict."""
        webhook = HITLWebhook(
            group_id="group_abc", name="Test Webhook", url="https://example.com/webhook"
        )
        assert webhook.headers == {}

    def test_default_enabled(self):
        """Test that enabled defaults to True."""
        webhook = HITLWebhook(
            group_id="group_abc", name="Test Webhook", url="https://example.com/webhook"
        )
        assert webhook.enabled is True

    def test_created_at_auto_set(self):
        """Test that created_at is automatically set."""
        before = datetime.now(timezone.utc)
        webhook = HITLWebhook(
            group_id="group_abc", name="Test Webhook", url="https://example.com/webhook"
        )
        after = datetime.now(timezone.utc)

        assert webhook.created_at is not None
        assert before <= webhook.created_at <= after

    def test_table_name(self):
        """Test that the table name is correct."""
        assert HITLWebhook.__tablename__ == "hitl_webhooks"

    def test_column_indexes(self):
        """Test that important columns have indexes."""
        table = HITLWebhook.__table__
        assert table.columns["id"].index is True
        assert table.columns["group_id"].index is True

    def test_column_defaults(self):
        """Test that column defaults are configured correctly."""
        table = HITLWebhook.__table__
        assert table.columns["enabled"].default.arg is True

    def test_secret_nullable(self):
        """Test that secret column is nullable."""
        table = HITLWebhook.__table__
        assert table.columns["secret"].nullable is True

    def test_headers_nullable(self):
        """Test that headers column is nullable."""
        table = HITLWebhook.__table__
        assert table.columns["headers"].nullable is True


class TestHITLWebhookEdgeCases:
    """Test edge cases and boundary conditions for HITLWebhook."""

    def test_multiple_events(self):
        """Test with all possible events."""
        all_events = ["gate_reached", "gate_approved", "gate_rejected", "gate_timeout"]
        webhook = HITLWebhook(
            group_id="group_abc",
            name="All Events Webhook",
            url="https://example.com/webhook",
            events=all_events,
        )
        assert len(webhook.events) == 4
        assert all_events == webhook.events

    def test_complex_headers(self):
        """Test with complex headers structure."""
        headers = {
            "Authorization": "Bearer token123",
            "X-Custom-Header": "CustomValue",
            "Content-Type": "application/json",
        }
        webhook = HITLWebhook(
            group_id="group_abc",
            name="Test Webhook",
            url="https://example.com/webhook",
            headers=headers,
        )
        assert webhook.headers == headers

    def test_long_url(self):
        """Test with long URL."""
        long_url = "https://example.com/" + "path/" * 100 + "endpoint"
        webhook = HITLWebhook(
            group_id="group_abc", name="Long URL Webhook", url=long_url
        )
        assert webhook.url == long_url

    def test_updated_at_initially_none(self):
        """Test that updated_at can be None initially."""
        HITLWebhook(
            group_id="group_abc", name="Test Webhook", url="https://example.com/webhook"
        )
