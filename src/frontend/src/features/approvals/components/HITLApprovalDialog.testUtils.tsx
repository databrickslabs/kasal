/**
 * Shared fixtures for the HITLApprovalDialog test files. Each test file still
 * declares its own vi.mock calls (they are hoisted per file); everything here
 * is plain data and render helpers.
 */
import React from 'react';
import { render } from '@testing-library/react';
import { ThemeProvider, createTheme } from '@mui/material/styles';
import { vi, beforeEach, afterEach } from 'vitest';

import HITLApprovalDialog from './HITLApprovalDialog';
import {
  HITLApprovalStatus,
  HITLApprovalResponse,
  ExecutionHITLStatus,
} from '../../../api/execution/HITLService';

const theme = createTheme();

// Mock data
export const createMockApproval = (overrides: Partial<HITLApprovalResponse> = {}): HITLApprovalResponse => ({
  id: 1,
  execution_id: 'exec-123',
  flow_id: 'flow-456',
  gate_node_id: 'gate-node-789',
  crew_sequence: 1,
  status: HITLApprovalStatus.PENDING,
  gate_config: { message: 'Please review and approve this task' },
  previous_crew_name: 'Research Crew',
  previous_crew_output: 'Task completed successfully with results...',
  flow_state_snapshot: {},
  responded_by: null,
  responded_at: null,
  approval_comment: null,
  rejection_reason: null,
  rejection_action: null,
  expires_at: new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString(), // 24 hours from now
  is_expired: false,
  created_at: new Date().toISOString(),
  group_id: 'group-1',
  ...overrides,
});

export const createMockExecutionStatus = (
  pendingApproval: HITLApprovalResponse | null = null
): ExecutionHITLStatus => ({
  execution_id: 'exec-123',
  has_pending_approval: pendingApproval !== null,
  pending_approval: pendingApproval,
  approval_history: [],
  total_gates_passed: 0,
});

export const APPROVED_RESPONSE = {
  success: true,
  approval_id: 1,
  status: HITLApprovalStatus.APPROVED,
  message: 'Approved',
  execution_resumed: true,
};

export const REJECTED_RESPONSE = {
  success: true,
  approval_id: 1,
  status: HITLApprovalStatus.REJECTED,
  message: 'Rejected',
  execution_resumed: false,
};

export const defaultProps = {
  open: true,
  executionId: 'exec-123',
  onClose: vi.fn(),
  onActionComplete: vi.fn(),
};

type DialogProps = React.ComponentProps<typeof HITLApprovalDialog>;

/** Render the dialog with the default props, overridden by `props`. */
export const renderDialog = (props: Partial<DialogProps> = {}) =>
  render(
    <ThemeProvider theme={theme}>
      <HITLApprovalDialog {...defaultProps} {...props} />
    </ThemeProvider>
  );

/** Fresh mocks and fake timers (advancing on their own) around every test. */
export const setupHITLTestLifecycle = () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.useFakeTimers({ shouldAdvanceTime: true });
  });

  afterEach(() => {
    vi.useRealTimers();
  });
};
