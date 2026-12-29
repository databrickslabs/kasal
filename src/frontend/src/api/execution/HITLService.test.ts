/**
 * Unit tests for HITLService: the approval endpoints (pending list, get, approve,
 * reject, execution status).
 */
import { vi, Mock, beforeEach, afterEach, describe, it, expect } from 'vitest';
import {
  HITLService,
  HITLApprovalStatus,
  HITLRejectionAction,
  HITLApprovalListResponse,
  HITLActionResponse,
  ExecutionHITLStatus,
  HITLApproveRequest,
  HITLRejectRequest,
} from './HITLService';
import { apiClient } from '../../shared/api/client';
import { createMockApproval } from './HITLService.testUtils';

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
  // Approval Endpoints Tests
  // ===========================================================================

  describe('getPendingApprovals', () => {
    it('should fetch pending approvals with default pagination', async () => {
      const mockResponse: HITLApprovalListResponse = {
        items: [createMockApproval()],
        total: 1,
        limit: 50,
        offset: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.getPendingApprovals();

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/pending', {
        params: { limit: 50, offset: 0 },
      });
      expect(result).toEqual(mockResponse);
    });

    it('should fetch pending approvals with custom pagination', async () => {
      const mockResponse: HITLApprovalListResponse = {
        items: [createMockApproval(), createMockApproval({ id: 2 })],
        total: 100,
        limit: 10,
        offset: 20,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.getPendingApprovals(10, 20);

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/pending', {
        params: { limit: 10, offset: 20 },
      });
      expect(result).toEqual(mockResponse);
      expect(result.items.length).toBe(2);
    });

    it('should handle empty pending approvals list', async () => {
      const mockResponse: HITLApprovalListResponse = {
        items: [],
        total: 0,
        limit: 50,
        offset: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.getPendingApprovals();

      expect(result.items).toEqual([]);
      expect(result.total).toBe(0);
    });

    it('should propagate API errors', async () => {
      const error = new Error('Network error');
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.getPendingApprovals()).rejects.toThrow('Network error');
    });
  });

  describe('getApproval', () => {
    it('should fetch a specific approval by ID', async () => {
      const mockApproval = createMockApproval({ id: 42 });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(42);

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/approvals/42');
      expect(result).toEqual(mockApproval);
      expect(result.id).toBe(42);
    });

    it('should fetch an approved approval', async () => {
      const mockApproval = createMockApproval({
        id: 10,
        status: HITLApprovalStatus.APPROVED,
        responded_by: 'user@example.com',
        responded_at: '2024-01-02T10:00:00Z',
        approval_comment: 'Looks good!',
      });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(10);

      expect(result.status).toBe(HITLApprovalStatus.APPROVED);
      expect(result.responded_by).toBe('user@example.com');
      expect(result.approval_comment).toBe('Looks good!');
    });

    it('should fetch a rejected approval', async () => {
      const mockApproval = createMockApproval({
        id: 11,
        status: HITLApprovalStatus.REJECTED,
        responded_by: 'admin@example.com',
        responded_at: '2024-01-02T11:00:00Z',
        rejection_reason: 'Data quality issues',
        rejection_action: HITLRejectionAction.REJECT,
      });
      (apiClient.get as Mock).mockResolvedValue({ data: mockApproval });

      const result = await HITLService.getApproval(11);

      expect(result.status).toBe(HITLApprovalStatus.REJECTED);
      expect(result.rejection_reason).toBe('Data quality issues');
      expect(result.rejection_action).toBe(HITLRejectionAction.REJECT);
    });

    it('should handle 404 error for non-existent approval', async () => {
      const error = { response: { status: 404 }, message: 'Not found' };
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.getApproval(9999)).rejects.toEqual(error);
    });
  });

  describe('approveGate', () => {
    it('should approve a gate without comment', async () => {
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 1,
        status: HITLApprovalStatus.APPROVED,
        message: 'Gate approved successfully',
        execution_resumed: true,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.approveGate(1);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/1/approve', {});
      expect(result).toEqual(mockResponse);
      expect(result.success).toBe(true);
      expect(result.execution_resumed).toBe(true);
    });

    it('should approve a gate with comment', async () => {
      const request: HITLApproveRequest = { comment: 'Reviewed and approved' };
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 2,
        status: HITLApprovalStatus.APPROVED,
        message: 'Gate approved successfully',
        execution_resumed: true,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.approveGate(2, request);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/2/approve', request);
      expect(result.success).toBe(true);
    });

    it('should handle approval with null comment', async () => {
      const request: HITLApproveRequest = { comment: null };
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 3,
        status: HITLApprovalStatus.APPROVED,
        message: 'Gate approved',
        execution_resumed: true,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.approveGate(3, request);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/3/approve', request);
      expect(result.success).toBe(true);
    });

    it('should handle approval failure when gate is expired', async () => {
      const error = {
        response: {
          status: 400,
          data: { detail: 'Gate has expired' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.approveGate(1)).rejects.toEqual(error);
    });

    it('should handle approval failure when already responded', async () => {
      const error = {
        response: {
          status: 409,
          data: { detail: 'Gate has already been responded to' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.approveGate(1)).rejects.toEqual(error);
    });
  });

  describe('rejectGate', () => {
    it('should reject a gate with reason only', async () => {
      const request: HITLRejectRequest = { reason: 'Quality issues detected' };
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 1,
        status: HITLApprovalStatus.REJECTED,
        message: 'Gate rejected',
        execution_resumed: false,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.rejectGate(1, request);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/1/reject', request);
      expect(result.status).toBe(HITLApprovalStatus.REJECTED);
      expect(result.execution_resumed).toBe(false);
    });

    it('should reject a gate with retry action', async () => {
      const request: HITLRejectRequest = {
        reason: 'Needs more data',
        action: HITLRejectionAction.RETRY,
      };
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 2,
        status: HITLApprovalStatus.RETRY,
        message: 'Gate rejected - retry scheduled',
        execution_resumed: false,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.rejectGate(2, request);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/2/reject', request);
      expect(result.status).toBe(HITLApprovalStatus.RETRY);
    });

    it('should reject a gate with reject action', async () => {
      const request: HITLRejectRequest = {
        reason: 'Results are invalid',
        action: HITLRejectionAction.REJECT,
      };
      const mockResponse: HITLActionResponse = {
        success: true,
        approval_id: 3,
        status: HITLApprovalStatus.REJECTED,
        message: 'Gate rejected - execution terminated',
        execution_resumed: false,
      };
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      const result = await HITLService.rejectGate(3, request);

      expect(apiClient.post).toHaveBeenCalledWith('/hitl/approvals/3/reject', request);
      expect(result.status).toBe(HITLApprovalStatus.REJECTED);
    });

    it('should handle rejection failure when gate is expired', async () => {
      const request: HITLRejectRequest = { reason: 'Too late' };
      const error = {
        response: {
          status: 400,
          data: { detail: 'Gate has expired' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.rejectGate(1, request)).rejects.toEqual(error);
    });

    it('should handle rejection failure for unauthorized user', async () => {
      const request: HITLRejectRequest = { reason: 'Not allowed' };
      const error = {
        response: {
          status: 403,
          data: { detail: 'User not authorized to reject this gate' },
        },
      };
      (apiClient.post as Mock).mockRejectedValue(error);

      await expect(HITLService.rejectGate(1, request)).rejects.toEqual(error);
    });
  });

  describe('getExecutionHITLStatus', () => {
    it('should fetch execution status with pending approval', async () => {
      const pendingApproval = createMockApproval();
      const mockStatus: ExecutionHITLStatus = {
        execution_id: 'exec-123',
        has_pending_approval: true,
        pending_approval: pendingApproval,
        approval_history: [],
        total_gates_passed: 0,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockStatus });

      const result = await HITLService.getExecutionHITLStatus('exec-123');

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/execution/exec-123');
      expect(result.has_pending_approval).toBe(true);
      expect(result.pending_approval).toEqual(pendingApproval);
    });

    it('asks pollers for the lean status without flow_state_snapshot', async () => {
      (apiClient.get as Mock).mockResolvedValue({ data: { execution_id: 'exec-1', has_pending_approval: false, approval_history: [], total_gates_passed: 0 } });
      const controller = new AbortController();

      await HITLService.getExecutionHITLStatus('exec-1', controller.signal, { includeSnapshot: false });

      expect(apiClient.get).toHaveBeenCalledWith('/hitl/execution/exec-1', {
        signal: controller.signal,
        params: { include_snapshot: false },
      });
    });

    it('should fetch execution status without pending approval', async () => {
      const mockStatus: ExecutionHITLStatus = {
        execution_id: 'exec-456',
        has_pending_approval: false,
        pending_approval: null,
        approval_history: [
          createMockApproval({ id: 1, status: HITLApprovalStatus.APPROVED }),
          createMockApproval({ id: 2, status: HITLApprovalStatus.APPROVED }),
        ],
        total_gates_passed: 2,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockStatus });

      const result = await HITLService.getExecutionHITLStatus('exec-456');

      expect(result.has_pending_approval).toBe(false);
      expect(result.pending_approval).toBeNull();
      expect(result.approval_history.length).toBe(2);
      expect(result.total_gates_passed).toBe(2);
    });

    it('should fetch execution status with mixed approval history', async () => {
      const mockStatus: ExecutionHITLStatus = {
        execution_id: 'exec-789',
        has_pending_approval: false,
        pending_approval: null,
        approval_history: [
          createMockApproval({ id: 1, status: HITLApprovalStatus.APPROVED }),
          createMockApproval({ id: 2, status: HITLApprovalStatus.REJECTED }),
          createMockApproval({ id: 3, status: HITLApprovalStatus.TIMEOUT }),
        ],
        total_gates_passed: 1,
      };
      (apiClient.get as Mock).mockResolvedValue({ data: mockStatus });

      const result = await HITLService.getExecutionHITLStatus('exec-789');

      expect(result.approval_history.length).toBe(3);
      expect(result.total_gates_passed).toBe(1);
    });

    it('should handle 404 for non-existent execution', async () => {
      const error = { response: { status: 404 }, message: 'Execution not found' };
      (apiClient.get as Mock).mockRejectedValue(error);

      await expect(HITLService.getExecutionHITLStatus('non-existent')).rejects.toEqual(error);
    });
  });

});
