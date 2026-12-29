/**
 * Unit tests for HITLService: response typing, edge cases, network errors and
 * end-to-end workflow scenarios.
 */
import { vi, Mock, beforeEach, afterEach, describe, it, expect } from 'vitest';
import {
  HITLService,
  HITLApprovalStatus,
  HITLTimeoutAction,
  HITLWebhookEvent,
  HITLApprovalListResponse,
  HITLActionResponse,
  ExecutionHITLStatus,
  HITLWebhookCreate,
  HITLWebhookUpdate,
} from './HITLService';
import { apiClient } from '../../shared/api/client';
import { createMockApproval, createMockWebhook } from './HITLService.testUtils';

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
  // Response Type Validation Tests
  // ===========================================================================

  describe('Response Type Validation', () => {
    it('should return correctly typed HITLApprovalResponse', async () => {
      const mockApproval = createMockApproval();
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(1);

      // Type assertions - these would fail at compile time if types are wrong
      expect(typeof result.id).toBe('number');
      expect(typeof result.execution_id).toBe('string');
      expect(typeof result.flow_id).toBe('string');
      expect(typeof result.gate_node_id).toBe('string');
      expect(typeof result.crew_sequence).toBe('number');
      expect(typeof result.status).toBe('string');
      expect(typeof result.gate_config).toBe('object');
      expect(typeof result.is_expired).toBe('boolean');
      expect(typeof result.created_at).toBe('string');
      expect(typeof result.group_id).toBe('string');
    });

    it('should return correctly typed HITLActionResponse', async () => {
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 1,
        status: HITLApprovalStatus.APPROVED,
        message: 'Approved',
        execution_resumed: true,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.approveGate(1);

      expect(typeof result.success).toBe('boolean');
      expect(typeof result.approval_id).toBe('number');
      expect(typeof result.status).toBe('string');
      expect(typeof result.message).toBe('string');
      expect(typeof result.execution_resumed).toBe('boolean');
    });

    it('should return correctly typed ExecutionHITLStatus', async () => {
      const mockStatus: ExecutionHITLStatus = {
        execution_id: 'exec-123',
        has_pending_approval: true,
        pending_approval: createMockApproval(),
        approval_history: [],
        total_gates_passed: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockStatus });

      const result = await HITLService.getExecutionHITLStatus('exec-123');

      expect(typeof result.execution_id).toBe('string');
      expect(typeof result.has_pending_approval).toBe('boolean');
      expect(typeof result.total_gates_passed).toBe('number');
      expect(Array.isArray(result.approval_history)).toBe(true);
    });

    it('should return correctly typed HITLWebhookResponse', async () => {
      const mockWebhook = createMockWebhook();
      (apiClient.get as Mock).mockResolvedValue({ data: mockWebhook });

      const result = await HITLService.getWebhook(1);

      expect(typeof result.id).toBe('number');
      expect(typeof result.name).toBe('string');
      expect(typeof result.url).toBe('string');
      expect(typeof result.enabled).toBe('boolean');
      expect(Array.isArray(result.events)).toBe(true);
      expect(typeof result.group_id).toBe('string');
      expect(typeof result.created_at).toBe('string');
    });

    it('should handle nullable fields in responses', async () => {
      const mockApproval = createMockApproval({
        previous_crew_name: null,
        previous_crew_output: null,
        flow_state_snapshot: null,
        responded_by: null,
        responded_at: null,
        approval_comment: null,
        rejection_reason: null,
        rejection_action: null,
        expires_at: null,
      });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(1);

      expect(result.previous_crew_name).toBeNull();
      expect(result.previous_crew_output).toBeNull();
      expect(result.flow_state_snapshot).toBeNull();
      expect(result.responded_by).toBeNull();
      expect(result.responded_at).toBeNull();
      expect(result.approval_comment).toBeNull();
      expect(result.rejection_reason).toBeNull();
      expect(result.rejection_action).toBeNull();
      expect(result.expires_at).toBeNull();
    });
  });

  // ===========================================================================
  // Edge Cases and Error Handling
  // ===========================================================================

  describe('Edge Cases', () => {
    it('should handle very large approval IDs', async () => {
      const largeId = 999999999;
      const mockApproval = createMockApproval({ id: largeId });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(largeId);

      expect(apiClient.get).toHaveBeenCalledWith(`/hitl/approvals/${largeId}`);
      expect(result.id).toBe(largeId);
    });

    it('should handle execution IDs with special characters', async () => {
      const executionId = 'exec-123-abc-456-def';
      const mockStatus: ExecutionHITLStatus = {
        execution_id: executionId,
        has_pending_approval: false,
        pending_approval: null,
        approval_history: [],
        total_gates_passed: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockStatus });

      const result = await HITLService.getExecutionHITLStatus(executionId);

      expect(apiClient.get).toHaveBeenCalledWith(`/hitl/execution/${executionId}`);
      expect(result.execution_id).toBe(executionId);
    });

    it('should handle very long webhook names', async () => {
      const longName = 'A'.repeat(255);
      const webhookCreate: HITLWebhookCreate = {
        name: longName,
        url: 'https://example.com/hook',
      };
      const mockResponse = createMockWebhook({ name: longName });
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.createWebhook(webhookCreate);

      expect(result.name).toBe(longName);
    });

    it('should handle empty gate config', async () => {
      const mockApproval = createMockApproval({ gate_config: {} });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(1);

      expect(result.gate_config).toEqual({});
    });

    it('should handle complex gate config', async () => {
      const complexConfig = {
        message: 'Review required',
        timeout_seconds: 7200,
        timeout_action: HITLTimeoutAction.AUTO_REJECT,
        require_comment: true,
        allowed_approvers: ['admin@example.com', 'manager@example.com'],
        custom_field: { nested: { deeply: 'value' } },
      };
      const mockApproval = createMockApproval({ gate_config: complexConfig });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(1);

      expect(result.gate_config).toEqual(complexConfig);
    });
  });

  describe('Network Error Handling', () => {
    it('should propagate network errors from getPendingApprovals', async () => {
      const networkError = new Error('Network error');
      (apiClient.get as Mock).mockRejectedValue(networkError);

      await expect(HITLService.getPendingApprovals()).rejects.toThrow('Network error');
    });

    it('should propagate timeout errors', async () => {
      const timeoutError = new Error('Request timeout');
      (apiClient.get as Mock).mockRejectedValue(timeoutError);

      await expect(HITLService.getApproval(1)).rejects.toThrow('Request timeout');
    });

    it('should handle 401 unauthorized errors', async () => {
      const error = {
        response: {
          status: 401,
          data: { detail: 'Unauthorized' },
        },
      };
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.listWebhooks()).rejects.toEqual(error);
    });

    it('should handle 500 internal server errors', async () => {
      const error = {
        response: {
          status: 500,
          data: { detail: 'Internal server error' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.approveGate(1)).rejects.toEqual(error);
    });
  });

  // ===========================================================================
  // Integration-like Tests
  // ===========================================================================

  describe('Workflow Integration Scenarios', () => {
    it('should simulate a complete approval workflow', async () => {
      // Step 1: Get pending approvals
      const pendingResponse: HITLApprovalListResponse = {
        items: [createMockApproval({ id: 1 })],
        total: 1,
        limit: 50,
        offset: 0,
      };
      (apiClient.get as Mock).mockResolvedValueOnce({ data: pendingResponse });

      const pending = await HITLService.getPendingApprovals();
      expect(pending.items).toHaveLength(1);

      // Step 2: Get approval details
      const approvalDetails = createMockApproval({ id: 1 });
      (apiClient.get as Mock).mockResolvedValueOnce({ data: approvalDetails });

      const details = await HITLService.getApproval(1);
      expect(details.status).toBe(HITLApprovalStatus.PENDING);

      // Step 3: Approve the gate
      const approveResponse: HITLActionResponse = {
        success: true,
        approval_id: 1,
        status: HITLApprovalStatus.APPROVED,
        message: 'Gate approved',
        execution_resumed: true,
      };
      (apiClient.post as Mock).mockResolvedValueOnce({ data: approveResponse });

      const approveResult = await HITLService.approveGate(1, { comment: 'Approved!' });
      expect(approveResult.success).toBe(true);
      expect(approveResult.execution_resumed).toBe(true);

      // Verify all API calls were made
      expect(apiClient.get).toHaveBeenCalledTimes(2);
      expect(apiClient.post).toHaveBeenCalledTimes(1);
    });

    it('should simulate a webhook lifecycle', async () => {
      // Step 1: Create webhook
      const webhookCreate: HITLWebhookCreate = {
        name: 'Notification Webhook',
        url: 'https://example.com/notify',
        enabled: true,
        events: [HITLWebhookEvent.GATE_REACHED],
      };
      const createdWebhook = createMockWebhook({
        id: 1,
        name: 'Notification Webhook',
        url: 'https://example.com/notify',
      });
      (apiClient.post as Mock).mockResolvedValueOnce({ data: createdWebhook });

      const created = await HITLService.createWebhook(webhookCreate);
      expect(created.id).toBe(1);

      // Step 2: Update webhook
      const webhookUpdate: HITLWebhookUpdate = {
        events: [HITLWebhookEvent.GATE_REACHED, HITLWebhookEvent.GATE_APPROVED],
      };
      const updatedWebhook = createMockWebhook({
        id: 1,
        events: [HITLWebhookEvent.GATE_REACHED, HITLWebhookEvent.GATE_APPROVED],
      });
      (apiClient.patch as Mock).mockResolvedValueOnce({ data: updatedWebhook });

      const updated = await HITLService.updateWebhook(1, webhookUpdate);
      expect(updated.events).toHaveLength(2);

      // Step 3: Delete webhook
      (apiClient.delete as Mock).mockResolvedValueOnce({});

      await HITLService.deleteWebhook(1);

      // Verify all API calls were made
      expect(apiClient.post).toHaveBeenCalledTimes(1);
      expect(apiClient.patch).toHaveBeenCalledTimes(1);
      expect(apiClient.delete).toHaveBeenCalledTimes(1);
    });

    it('should simulate checking execution status during flow', async () => {
      const executionId = 'exec-workflow-001';

      // Initially has pending approval
      const initialStatus: ExecutionHITLStatus = {
        execution_id: executionId,
        has_pending_approval: true,
        pending_approval: createMockApproval({ status: HITLApprovalStatus.PENDING }),
        approval_history: [],
        total_gates_passed: 0,
      };
      (apiClient.get as Mock).mockResolvedValueOnce({ data: initialStatus });

      const status1 = await HITLService.getExecutionHITLStatus(executionId);
      expect(status1.has_pending_approval).toBe(true);

      // After approval, no more pending
      const afterApprovalStatus: ExecutionHITLStatus = {
        execution_id: executionId,
        has_pending_approval: false,
        pending_approval: null,
        approval_history: [
          createMockApproval({
            status: HITLApprovalStatus.APPROVED,
            responded_at: '2024-01-01T12:00:00Z',
          }),
        ],
        total_gates_passed: 1,
      };
      (apiClient.get as Mock).mockResolvedValueOnce({ data: afterApprovalStatus });

      const status2 = await HITLService.getExecutionHITLStatus(executionId);
      expect(status2.has_pending_approval).toBe(false);
      expect(status2.total_gates_passed).toBe(1);
    });
  });
});
