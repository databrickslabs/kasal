"""HITL router: webhook list, create, get, update and delete endpoints."""

from unittest.mock import AsyncMock

import pytest

from src.api.hitl_router import (
    create_webhook,
    delete_webhook,
    get_webhook,
    list_webhooks,
    update_webhook,
)
from src.core.exceptions import KasalError, NotFoundError
from src.schemas.hitl import (
    HITLWebhookCreate,
    HITLWebhookEventEnum,
    HITLWebhookListResponse,
    HITLWebhookResponse,
    HITLWebhookUpdate,
)
from src.services.hitl.webhook import HITLWebhookNotFoundError, HITLWebhookServiceError
from src.utils.user_context import GroupContext


class TestListWebhooks:
    """Tests for list_webhooks endpoint."""

    @pytest.mark.asyncio
    async def test_list_webhooks_success(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_list_response: HITLWebhookListResponse,
    ):
        """Test successful listing of webhooks."""
        mock_webhook_service.list_webhooks.return_value = sample_webhook_list_response

        result = await list_webhooks(
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.total == 1
        assert len(result.items) == 1
        assert result.items[0].name == "Test Webhook"
        mock_webhook_service.list_webhooks.assert_called_once_with(
            group_id=mock_group_context.primary_group_id
        )

    @pytest.mark.asyncio
    async def test_list_webhooks_empty(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test listing when no webhooks exist."""
        mock_webhook_service.list_webhooks.return_value = HITLWebhookListResponse(
            items=[],
            total=0,
        )

        result = await list_webhooks(
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.total == 0
        assert len(result.items) == 0

    @pytest.mark.asyncio
    async def test_list_webhooks_service_error(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_webhook_service.list_webhooks.side_effect = HITLWebhookServiceError(
            "Database error"
        )

        with pytest.raises(KasalError) as exc_info:
            await list_webhooks(
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500


class TestCreateWebhook:
    """Tests for create_webhook endpoint."""

    @pytest.mark.asyncio
    async def test_create_webhook_success(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_response: HITLWebhookResponse,
    ):
        """Test successful creation of a webhook."""
        mock_webhook_service.create_webhook.return_value = sample_webhook_response
        webhook_data = HITLWebhookCreate(
            name="Test Webhook",
            url="https://example.com/webhook",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_REACHED],
        )

        result = await create_webhook(
            webhook_data=webhook_data,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.id == 1
        assert result.name == "Test Webhook"
        mock_webhook_service.create_webhook.assert_called_once_with(
            webhook_data=webhook_data,
            group_id=mock_group_context.primary_group_id,
        )

    @pytest.mark.asyncio
    async def test_create_webhook_with_secret(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_response: HITLWebhookResponse,
    ):
        """Test creation of webhook with secret."""
        mock_webhook_service.create_webhook.return_value = sample_webhook_response
        webhook_data = HITLWebhookCreate(
            name="Secure Webhook",
            url="https://example.com/webhook",
            enabled=True,
            events=[HITLWebhookEventEnum.GATE_REACHED],
            secret="my-secret-key",
        )

        result = await create_webhook(
            webhook_data=webhook_data,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result is not None
        mock_webhook_service.create_webhook.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_webhook_service_error(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_webhook_service.create_webhook.side_effect = HITLWebhookServiceError(
            "Failed to create webhook"
        )
        webhook_data = HITLWebhookCreate(
            name="Test",
            url="https://example.com/webhook",
        )

        with pytest.raises(KasalError) as exc_info:
            await create_webhook(
                webhook_data=webhook_data,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500


class TestGetWebhook:
    """Tests for get_webhook endpoint."""

    @pytest.mark.asyncio
    async def test_get_webhook_success(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_response: HITLWebhookResponse,
    ):
        """Test successful retrieval of a webhook."""
        mock_webhook_service.get_webhook.return_value = sample_webhook_response

        result = await get_webhook(
            webhook_id=1,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.id == 1
        assert result.name == "Test Webhook"
        mock_webhook_service.get_webhook.assert_called_once_with(
            webhook_id=1,
            group_id=mock_group_context.primary_group_id,
        )

    @pytest.mark.asyncio
    async def test_get_webhook_not_found(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test retrieval of non-existent webhook (404)."""
        mock_webhook_service.get_webhook.side_effect = HITLWebhookNotFoundError(
            "Webhook 999 not found"
        )

        with pytest.raises(NotFoundError) as exc_info:
            await get_webhook(
                webhook_id=999,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404
        assert "Webhook 999 not found" in exc_info.value.detail

    @pytest.mark.asyncio
    async def test_get_webhook_service_error(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_webhook_service.get_webhook.side_effect = HITLWebhookServiceError(
            "Database error"
        )

        with pytest.raises(KasalError) as exc_info:
            await get_webhook(
                webhook_id=1,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500


class TestUpdateWebhook:
    """Tests for update_webhook endpoint."""

    @pytest.mark.asyncio
    async def test_update_webhook_success(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_response: HITLWebhookResponse,
    ):
        """Test successful update of a webhook."""
        updated_response = sample_webhook_response.model_copy()
        updated_response.name = "Updated Webhook"
        mock_webhook_service.update_webhook.return_value = updated_response

        webhook_data = HITLWebhookUpdate(name="Updated Webhook")

        result = await update_webhook(
            webhook_id=1,
            webhook_data=webhook_data,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.name == "Updated Webhook"
        mock_webhook_service.update_webhook.assert_called_once_with(
            webhook_id=1,
            webhook_data=webhook_data,
            group_id=mock_group_context.primary_group_id,
        )

    @pytest.mark.asyncio
    async def test_update_webhook_partial(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
        sample_webhook_response: HITLWebhookResponse,
    ):
        """Test partial update of a webhook."""
        updated_response = sample_webhook_response.model_copy()
        updated_response.enabled = False
        mock_webhook_service.update_webhook.return_value = updated_response

        webhook_data = HITLWebhookUpdate(enabled=False)

        result = await update_webhook(
            webhook_id=1,
            webhook_data=webhook_data,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result.enabled is False

    @pytest.mark.asyncio
    async def test_update_webhook_not_found(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test update of non-existent webhook (404)."""
        mock_webhook_service.update_webhook.side_effect = HITLWebhookNotFoundError(
            "Webhook 999 not found"
        )
        webhook_data = HITLWebhookUpdate(name="Updated")

        with pytest.raises(NotFoundError) as exc_info:
            await update_webhook(
                webhook_id=999,
                webhook_data=webhook_data,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_update_webhook_service_error(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_webhook_service.update_webhook.side_effect = HITLWebhookServiceError(
            "Database error"
        )
        webhook_data = HITLWebhookUpdate(name="Updated")

        with pytest.raises(KasalError) as exc_info:
            await update_webhook(
                webhook_id=1,
                webhook_data=webhook_data,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500


class TestDeleteWebhook:
    """Tests for delete_webhook endpoint."""

    @pytest.mark.asyncio
    async def test_delete_webhook_success(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test successful deletion of a webhook."""
        mock_webhook_service.delete_webhook.return_value = None

        result = await delete_webhook(
            webhook_id=1,
            service=mock_webhook_service,
            group_context=mock_group_context,
        )

        assert result is None
        mock_webhook_service.delete_webhook.assert_called_once_with(
            webhook_id=1,
            group_id=mock_group_context.primary_group_id,
        )

    @pytest.mark.asyncio
    async def test_delete_webhook_not_found(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test deletion of non-existent webhook (404)."""
        mock_webhook_service.delete_webhook.side_effect = HITLWebhookNotFoundError(
            "Webhook 999 not found"
        )

        with pytest.raises(NotFoundError) as exc_info:
            await delete_webhook(
                webhook_id=999,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 404

    @pytest.mark.asyncio
    async def test_delete_webhook_service_error(
        self,
        mock_webhook_service: AsyncMock,
        mock_group_context: GroupContext,
    ):
        """Test handling of service error (500)."""
        mock_webhook_service.delete_webhook.side_effect = HITLWebhookServiceError(
            "Database error"
        )

        with pytest.raises(KasalError) as exc_info:
            await delete_webhook(
                webhook_id=1,
                service=mock_webhook_service,
                group_context=mock_group_context,
            )

        assert exc_info.value.status_code == 500
