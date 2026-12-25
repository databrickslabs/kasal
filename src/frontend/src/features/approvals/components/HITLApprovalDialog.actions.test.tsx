/**
 * HITLApprovalDialog: the approve and reject flows, and expired gates.
 * Shared fixtures live in HITLApprovalDialog.testUtils.tsx.
 */
import { screen, fireEvent, waitFor } from '@testing-library/react';
import { vi, describe, it, expect } from 'vitest';

import { HITLRejectionAction, HITLApprovalResponse } from '../../../api/execution/HITLService';
import {
  APPROVED_RESPONSE,
  REJECTED_RESPONSE,
  createMockApproval,
  createMockExecutionStatus,
  defaultProps,
  renderDialog,
  setupHITLTestLifecycle,
} from './HITLApprovalDialog.testUtils';

// The dialog now uses react-router's useNavigate (config-editor deep-link). These
// unit tests don't exercise navigation, so stub the hook to avoid needing a Router.
vi.mock('react-router-dom', async (importOriginal) => ({
  ...(await importOriginal<typeof import('react-router-dom')>()),
  useNavigate: () => vi.fn(),
}));

// Must use vi.hoisted for variables referenced in vi.mock
const mocks = vi.hoisted(() => ({
  mockGetExecutionHITLStatus: vi.fn(),
  mockApproveGate: vi.fn(),
  mockRejectGate: vi.fn(),
  mockGetApproval: vi.fn(),
}));

// Mock HITLService
vi.mock('../../../api/execution/HITLService', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../../../api/execution/HITLService')>();
  return {
    ...actual,
    HITLService: {
      getExecutionHITLStatus: mocks.mockGetExecutionHITLStatus,
      approveGate: mocks.mockApproveGate,
      rejectGate: mocks.mockRejectGate,
      getApproval: mocks.mockGetApproval,
    },
  };
});

/** The status endpoint reports this approval as pending. */
const givenPending = (overrides: Partial<HITLApprovalResponse> = {}) =>
  mocks.mockGetExecutionHITLStatus.mockResolvedValue(createMockExecutionStatus(createMockApproval(overrides)));

setupHITLTestLifecycle();

describe('HITLApprovalDialog — Approve Action', () => {
  it('shows approve and reject buttons when approval exists', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument();
      expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument();
    });
  });

  // Approving used to open a SECOND dialog whose only content was an optional
  // comment box, so the common case cost two clicks. Approve now commits
  // immediately and the comment lives inline on the main view.
  it('approves in a single click, with no confirmation step', async () => {
    givenPending();
    mocks.mockApproveGate.mockResolvedValue(APPROVED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /approve/i }));

    await waitFor(() => {
      expect(mocks.mockApproveGate).toHaveBeenCalled();
    });
    expect(screen.queryByRole('button', { name: /confirm approval/i })).not.toBeInTheDocument();
    expect(screen.queryByText('Approve Gate')).not.toBeInTheDocument();
  });

  it('offers the optional comment inline, without a second step', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => {
      expect(screen.getByLabelText(/comment/i)).toBeInTheDocument();
    });
  });

  it('calls approveGate when confirming approval', async () => {
    givenPending();
    mocks.mockApproveGate.mockResolvedValue(APPROVED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /approve/i }));

    await waitFor(() => {
      expect(mocks.mockApproveGate).toHaveBeenCalledWith(1, { comment: undefined });
    });
  });
});

describe('HITLApprovalDialog — Approve Action: completion and comment', () => {
  it('calls onActionComplete with approve after successful approval', async () => {
    givenPending();
    mocks.mockApproveGate.mockResolvedValue(APPROVED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /approve/i }));

    await waitFor(() => {
      expect(defaultProps.onActionComplete).toHaveBeenCalledWith('approve');
      expect(defaultProps.onClose).toHaveBeenCalled();
    });
  });

  it('includes comment when provided during approval', async () => {
    givenPending();
    mocks.mockApproveGate.mockResolvedValue(APPROVED_RESPONSE);
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument();
    });

    const commentInput = screen.getByLabelText(/comment/i);
    fireEvent.change(commentInput, { target: { value: 'Looks good to proceed' } });

    fireEvent.click(screen.getByRole('button', { name: /approve/i }));

    await waitFor(() => {
      expect(mocks.mockApproveGate).toHaveBeenCalledWith(1, { comment: 'Looks good to proceed' });
    });
  });
});

describe('HITLApprovalDialog — Approve Action: leaving the reject step', () => {
  it('offers a way back out of the reject step', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /back/i })).toBeInTheDocument();
    });
  });

  it('returns to the default view when back is clicked', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /back/i })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole('button', { name: /back/i }));

    await waitFor(() => {
      expect(screen.getByText('Human Approval Required')).toBeInTheDocument();
    });
  });

  it('changes the rejection action and returns to the default view via Back', async () => {
    givenPending();
    renderDialog();
    fireEvent.click(await screen.findByRole('button', { name: /^reject$/i }));
    await screen.findByLabelText(/Rejection Reason/i);
    // Change the rejection Action select (covers the onChange handler).
    fireEvent.mouseDown(screen.getByRole('combobox'));
    fireEvent.click(await screen.findByRole('option', { name: /Retry/i }));
    // Back to the default approve/reject view.
    fireEvent.click(screen.getByRole('button', { name: /back/i }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /^approve$/i })).toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — Reject Action: the reject step', () => {
  it('switches to reject form when Reject button is clicked', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByText('Please provide a reason for rejection.')).toBeInTheDocument();
      expect(screen.getByLabelText(/rejection reason/i)).toBeInTheDocument();
    });
  });

  it('shows Reject Gate as title when in reject mode', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByText('Reject Gate')).toBeInTheDocument();
    });
  });

  it('shows rejection action dropdown with options', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      // The Action label is rendered multiple times by MUI (label + legend)
      const actionLabels = screen.getAllByText('Action');
      expect(actionLabels.length).toBeGreaterThan(0);
    });
  });
});

describe('HITLApprovalDialog — Reject Action: the reason', () => {
  it('disables Confirm Rejection button when reason is empty', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      const confirmButton = screen.getByRole('button', { name: /confirm rejection/i });
      expect(confirmButton).toBeDisabled();
    });
  });

  it('enables Confirm Rejection button when reason is provided', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByLabelText(/rejection reason/i)).toBeInTheDocument();
    });

    const reasonInput = screen.getByLabelText(/rejection reason/i);
    fireEvent.change(reasonInput, { target: { value: 'Data quality issues' } });

    await waitFor(() => {
      const confirmButton = screen.getByRole('button', { name: /confirm rejection/i });
      expect(confirmButton).not.toBeDisabled();
    });
  });

  it('tool_call gates: reason is optional — empty reason submits with a generic fallback', async () => {
    givenPending({
      gate_config: { kind: 'tool_call', tool_name: 'SerperDevTool', agent_role: 'Researcher' },
    });
    mocks.mockRejectGate.mockResolvedValue(REJECTED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByText('Optionally add a reason for rejection.')).toBeInTheDocument();
    });

    const confirmButton = screen.getByRole('button', { name: /confirm rejection/i });
    expect(confirmButton).not.toBeDisabled();

    fireEvent.click(confirmButton);

    await waitFor(() => {
      expect(mocks.mockRejectGate).toHaveBeenCalledWith(1, {
        reason: 'Denied',
        action: HITLRejectionAction.REJECT,
      });
    });
  });
});

describe('HITLApprovalDialog — Reject Action: confirming', () => {
  it('calls rejectGate when confirming rejection', async () => {
    givenPending();
    mocks.mockRejectGate.mockResolvedValue(REJECTED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));
    await waitFor(() => expect(screen.getByLabelText(/rejection reason/i)).toBeInTheDocument());
    fireEvent.change(screen.getByLabelText(/rejection reason/i), { target: { value: 'Need more information' } });
    fireEvent.click(screen.getByRole('button', { name: /confirm rejection/i }));

    await waitFor(() => {
      expect(mocks.mockRejectGate).toHaveBeenCalledWith(1, {
        reason: 'Need more information',
        action: HITLRejectionAction.REJECT,
      });
    });
  });

  it('calls onActionComplete with reject after successful rejection', async () => {
    givenPending();
    mocks.mockRejectGate.mockResolvedValue(REJECTED_RESPONSE);
    renderDialog();

    await waitFor(() => expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: /reject/i }));
    await waitFor(() => expect(screen.getByLabelText(/rejection reason/i)).toBeInTheDocument());
    fireEvent.change(screen.getByLabelText(/rejection reason/i), { target: { value: 'Rejected' } });
    fireEvent.click(screen.getByRole('button', { name: /confirm rejection/i }));

    await waitFor(() => {
      expect(defaultProps.onActionComplete).toHaveBeenCalledWith('reject');
      expect(defaultProps.onClose).toHaveBeenCalled();
    });
  });

  it('calls rejectGate with the reason and action on confirm', async () => {
    givenPending();
    mocks.mockRejectGate.mockResolvedValue(REJECTED_RESPONSE);
    renderDialog();
    fireEvent.click(await screen.findByRole('button', { name: /^reject$/i }));
    const reason = await screen.findByLabelText(/Rejection Reason/i);
    fireEvent.change(reason, { target: { value: 'Not good enough' } });
    fireEvent.click(screen.getByRole('button', { name: /confirm rejection/i }));
    await waitFor(() => {
      expect(mocks.mockRejectGate).toHaveBeenCalledWith(
        1,
        expect.objectContaining({ reason: 'Not good enough' })
      );
    });
  });
});

describe('HITLApprovalDialog — Expired Approval', () => {
  const expired = { is_expired: true, expires_at: new Date(Date.now() - 1000).toISOString() };

  it('disables Approve button when approval is expired', async () => {
    givenPending(expired);
    renderDialog();

    await waitFor(() => {
      const approveButton = screen.getByRole('button', { name: /approve/i });
      expect(approveButton).toBeDisabled();
    });
  });

  it('disables Reject button when approval is expired', async () => {
    givenPending(expired);
    renderDialog();

    await waitFor(() => {
      const rejectButton = screen.getByRole('button', { name: /reject/i });
      expect(rejectButton).toBeDisabled();
    });
  });
});
