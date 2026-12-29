/**
 * Test-data factories shared by the HITLService test files.
 */
import {
  HITLApprovalStatus,
  HITLWebhookEvent,
  HITLApprovalResponse,
  HITLWebhookResponse,
} from './HITLService';

export const createMockApproval = (overrides: Partial<HITLApprovalResponse> = {}): HITLApprovalResponse => ({
  id: 1,
  execution_id: 'exec-123',
  flow_id: 'flow-456',
  gate_node_id: 'gate-789',
  crew_sequence: 1,
  status: HITLApprovalStatus.PENDING,
  gate_config: { message: 'Approve to continue', timeout_seconds: 3600 },
  previous_crew_name: 'Research Crew',
  previous_crew_output: 'Research results here',
  flow_state_snapshot: { currentStep: 1 },
  responded_by: null,
  responded_at: null,
  approval_comment: null,
  rejection_reason: null,
  rejection_action: null,
  expires_at: '2024-12-31T23:59:59Z',
  is_expired: false,
  created_at: '2024-01-01T00:00:00Z',
  group_id: 'group-001',
  ...overrides,
});

export const createMockWebhook = (overrides: Partial<HITLWebhookResponse> = {}): HITLWebhookResponse => ({
  id: 1,
  name: 'Test Webhook',
  url: 'https://example.com/webhook',
  enabled: true,
  events: [HITLWebhookEvent.GATE_REACHED, HITLWebhookEvent.GATE_APPROVED],
  headers: { 'X-Custom-Header': 'value' },
  group_id: 'group-001',
  created_at: '2024-01-01T00:00:00Z',
  updated_at: null,
  ...overrides,
});
