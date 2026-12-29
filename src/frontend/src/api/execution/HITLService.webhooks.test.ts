/**
 * Unit tests for HITLService: the webhook endpoints and the enum values.
 */
import { vi, Mock, beforeEach, afterEach, describe, it, expect } from 'vitest';
import {
  HITLService,
  HITLApprovalStatus,
  HITLTimeoutAction,
  HITLRejectionAction,
  HITLWebhookEvent,
  HITLWebhookListResponse,
  HITLWebhookCreate,
  HITLWebhookUpdate,
} from './HITLService';
import { apiClient } from '../../shared/api/client';
import { createMockWebhook } from './HITLService.testUtils';

vi.mock('../../shared/api/client', () => ({
  apiClient: {
    get: vi.fn(),
    post: vi.fn(),
    put: vi.fn(),
    delete: vi.fn(),
    patch: vi.fn(),
  },
}));

describe('HITLService', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  afterEach(() => {
    vi.resetAllMocks();
  });


  // ===========================================================================
  // Webhook Endpoints Tests
  // ===========================================================================

  describe('listWebhooks', () => {
    it('should fetch all webhooks', async () => {
      const mockResponse: HITLWebhookListResponse = {
        items: [
          createMockWebhook({ id: 1, name: 'Webhook 1' }),
          createMockWebhook({ id: 2, name: 'Webhook 2' }),
        ],
        total: 2,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.listWebhooks();

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/webhooks');
      expect(result).toEqual(mockResponse);
      expect(result.items.length).toBe(2);
    });

    it('should handle empty webhooks list', async () => {
      const mockResponse: HITLWebhookListResponse = {
        items: [],
        total: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.listWebhooks();

      expect(result.items).toEqual([]);
      expect(result.total).toBe(0);
    });

    it('should propagate API errors', async () => {
      const error = new Error('Service unavailable');
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.listWebhooks()).rejects.toThrow('Service unavailable');
    });
  });

  describe('createWebhook', () => {
    it('should create a webhook with minimal configuration', async () => {
      const webhookCreate: HITLWebhookCreate = {
        name: 'New Webhook',
        url: 'https://example.com/hook',
      };
      const mockResponse = createMockWebhook({
        id: 5,
        name: 'New Webhook',
        url: 'https://example.com/hook',
        enabled: true,
        events: [],
      });
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.createWebhook(webhookCreate);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/webhooks', webhookCreate);
      expect(result.id).toBe(5);
      expect(result.name).toBe('New Webhook');
    });

    it('should create a webhook with full configuration', async () => {
      const webhookCreate: HITLWebhookCreate = {
        name: 'Full Webhook',
        url: 'https://example.com/full-hook',
        enabled: false,
        events: [
          HITLWebhookEvent.GATE_REACHED,
          HITLWebhookEvent.GATE_APPROVED,
          HITLWebhookEvent.GATE_REJECTED,
          HITLWebhookEvent.GATE_TIMEOUT,
        ],
        headers: { Authorization: 'Bearer token123' },
        secret: 'webhook-secret',
      };
      const mockResponse = createMockWebhook({
        id: 6,
        name: 'Full Webhook',
        url: 'https://example.com/full-hook',
        enabled: false,
        events: webhookCreate.events!,
        headers: webhookCreate.headers,
      });
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.createWebhook(webhookCreate);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/webhooks', webhookCreate);
      expect(result.enabled).toBe(false);
      expect(result.events).toHaveLength(4);
    });

    it('should handle validation errors', async () => {
      const webhookCreate: HITLWebhookCreate = {
        name: '',
        url: 'invalid-url',
      };
      const error = {
        response: {
          status: 422,
          data: { detail: 'Invalid URL format' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.createWebhook(webhookCreate)).rejects.toEqual(error);
    });
  });

  describe('getWebhook', () => {
    it('should fetch a specific webhook by ID', async () => {
      const mockWebhook = createMockWebhook({ id: 10 });
      (apiClient.get as Mock).mockResolvedValue({ data: mockWebhook });

      const result = await HITLService.getWebhook(10);

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/webhooks/10');
      expect(result.id).toBe(10);
    });

    it('should handle 404 for non-existent webhook', async () => {
      const error = { response: { status: 404 }, message: 'Webhook not found' };
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.getWebhook(9999)).rejects.toEqual(error);
    });
  });

  describe('updateWebhook', () => {
    it('should update webhook name only', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        name: 'Updated Name',
      };
      const mockResponse = createMockWebhook({
        id: 1,
        name: 'Updated Name',
        updated_at: '2024-01-02T00:00:00Z',
      });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(1, webhookUpdate);

      expect(apiClient.patch).toHaveBeenCalledWith('/hitl/webhooks/1', webhookUpdate);
      expect(result.name).toBe('Updated Name');
      expect(result.updated_at).toBe('2024-01-02T00:00:00Z');
    });

    it('should update webhook URL', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        url: 'https://new-endpoint.example.com/hook',
      };
      const mockResponse = createMockWebhook({
        id: 2,
        url: 'https://new-endpoint.example.com/hook',
      });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(2, webhookUpdate);

      expect(apiClient.patch).toHaveBeenCalledWith('/hitl/webhooks/2', webhookUpdate);
      expect(result.url).toBe('https://new-endpoint.example.com/hook');
    });

    it('should toggle webhook enabled status', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        enabled: false,
      };
      const mockResponse = createMockWebhook({ id: 3, enabled: false });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(3, webhookUpdate);

      expect(result.enabled).toBe(false);
    });

    it('should update webhook events', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        events: [HITLWebhookEvent.GATE_TIMEOUT],
      };
      const mockResponse = createMockWebhook({
        id: 4,
        events: [HITLWebhookEvent.GATE_TIMEOUT],
      });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(4, webhookUpdate);

      expect(result.events).toEqual([HITLWebhookEvent.GATE_TIMEOUT]);
    });

    it('should update webhook headers', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        headers: { 'X-New-Header': 'new-value' },
      };
      const mockResponse = createMockWebhook({
        id: 5,
        headers: { 'X-New-Header': 'new-value' },
      });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(5, webhookUpdate);

      expect(result.headers).toEqual({ 'X-New-Header': 'new-value' });
    });

    it('should clear webhook headers by setting to null', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        headers: null,
      };
      const mockResponse = createMockWebhook({ id: 6, headers: null });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(6, webhookUpdate);

      expect(result.headers).toBeNull();
    });

    it('should update multiple fields at once', async () => {
      const webhookUpdate: HITLWebhookUpdate = {
        name: 'Fully Updated',
        url: 'https://updated.example.com',
        enabled: true,
        events: [HITLWebhookEvent.GATE_APPROVED, HITLWebhookEvent.GATE_REJECTED],
        headers: { 'Authorization': 'Bearer updated-token' },
        secret: 'new-secret',
      };
      const mockResponse = createMockWebhook({
        id: 7,
        name: 'Fully Updated',
        url: 'https://updated.example.com',
        enabled: true,
        events: webhookUpdate.events!,
        headers: webhookUpdate.headers,
      });
      (apiClient.patch as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.updateWebhook(7, webhookUpdate);

      expect(apiClient.patch).toHaveBeenCalledWith('/hitl/webhooks/7', webhookUpdate);
      expect(result.name).toBe('Fully Updated');
      expect(result.events).toHaveLength(2);
    });

    it('should handle 404 for non-existent webhook', async () => {
      const webhookUpdate: HITLWebhookUpdate = { name: 'Updated' };
      const error = { response: { status: 404 }, message: 'Webhook not found' };
      (apiClient.patch as Mock).mockRejectedValue(error);

      await expect(HITLService.updateWebhook(9999, webhookUpdate)).rejects.toEqual(error);
    });
  });

  describe('deleteWebhook', () => {
    it('should delete a webhook successfully', async () => {
      (apiClient.delete as Mock).mockResolvedValue({});

      await HITLService.deleteWebhook(1);

      expect(apiClient.delete).toHaveBeenCalledWith('/hitl/webhooks/1');
    });

    it('should handle 404 for non-existent webhook', async () => {
      const error = { response: { status: 404 }, message: 'Webhook not found' };
      (apiClient.delete as Mock).mockRejectedValue(error);

      await expect(HITLService.deleteWebhook(9999)).rejects.toEqual(error);
    });

    it('should propagate server errors', async () => {
      const error = { response: { status: 500 }, message: 'Internal server error' };
      (apiClient.delete as Mock).mockRejectedValue(error);

      await expect(HITLService.deleteWebhook(1)).rejects.toEqual(error);
    });
  });

  // ===========================================================================
  // Type and Enum Tests
  // ===========================================================================

  describe('Enum Values', () => {
    it('should have correct HITLApprovalStatus values', () => {
      expect(HITLApprovalStatus.PENDING).toBe('pending');
      expect(HITLApprovalStatus.APPROVED).toBe('approved');
      expect(HITLApprovalStatus.REJECTED).toBe('rejected');
      expect(HITLApprovalStatus.TIMEOUT).toBe('timeout');
      expect(HITLApprovalStatus.RETRY).toBe('retry');
    });

    it('should have correct HITLTimeoutAction values', () => {
      expect(HITLTimeoutAction.AUTO_REJECT).toBe('auto_reject');
      expect(HITLTimeoutAction.FAIL).toBe('fail');
    });

    it('should have correct HITLRejectionAction values', () => {
      expect(HITLRejectionAction.REJECT).toBe('reject');
      expect(HITLRejectionAction.RETRY).toBe('retry');
    });

    it('should have correct HITLWebhookEvent values', () => {
      expect(HITLWebhookEvent.GATE_REACHED).toBe('gate_reached');
      expect(HITLWebhookEvent.GATE_APPROVED).toBe('gate_approved');
      expect(HITLWebhookEvent.GATE_REJECTED).toBe('gate_rejected');
      expect(HITLWebhookEvent.GATE_TIMEOUT).toBe('gate_timeout');
    });
  });

});
