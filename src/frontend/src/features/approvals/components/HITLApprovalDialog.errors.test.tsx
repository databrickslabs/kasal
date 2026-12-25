/**
 * HITLApprovalDialog: fetch and action errors, closing, and when it must not fetch.
 * Shared fixtures live in HITLApprovalDialog.testUtils.tsx.
 */
import { screen, fireEvent, waitFor } from '@testing-library/react';
import { vi, describe, it, expect } from 'vitest';

import { HITLApprovalResponse } from '../../../api/execution/HITLService';
import {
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

describe('HITLApprovalDialog — Error Handling: fetching', () => {
  it('shows error alert when fetching approval fails', async () => {
    mocks.mockGetExecutionHITLStatus.mockRejectedValue(new Error('Network error'));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Network error')).toBeInTheDocument();
    });
  });

  it('shows retry button when fetch fails', async () => {
    mocks.mockGetExecutionHITLStatus.mockRejectedValue(new Error('Network error'));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /retry/i })).toBeInTheDocument();
    });
  });

  it('retries fetch when retry button is clicked', async () => {
    mocks.mockGetExecutionHITLStatus.mockRejectedValueOnce(new Error('Network error'));
    const mockApproval = createMockApproval();
    mocks.mockGetExecutionHITLStatus.mockResolvedValueOnce(createMockExecutionStatus(mockApproval));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /retry/i })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole('button', { name: /retry/i }));

    await waitFor(() => {
      expect(mocks.mockGetExecutionHITLStatus).toHaveBeenCalledTimes(2);
    });
  });
});

describe('HITLApprovalDialog — Error Handling: actions', () => {
  it('shows error when approval action fails', async () => {
    givenPending();
    mocks.mockApproveGate.mockRejectedValue(new Error('Approval failed'));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /approve/i })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole('button', { name: /approve/i }));

    await waitFor(() => {
      expect(screen.getByText('Approval failed')).toBeInTheDocument();
    });
  });

  it('shows error when rejection action fails', async () => {
    givenPending();
    mocks.mockRejectGate.mockRejectedValue(new Error('Rejection failed'));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /reject/i })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole('button', { name: /reject/i }));

    await waitFor(() => {
      expect(screen.getByLabelText(/rejection reason/i)).toBeInTheDocument();
    });

    fireEvent.change(screen.getByLabelText(/rejection reason/i), {
      target: { value: 'Rejected' },
    });

    fireEvent.click(screen.getByRole('button', { name: /confirm rejection/i }));

    await waitFor(() => {
      expect(screen.getByText('Rejection failed')).toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — Dialog Close', () => {
  it('calls onClose when close button is clicked', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Human Approval Required')).toBeInTheDocument();
    });

    const closeButtons = screen.getAllByRole('button');
    const closeButton = closeButtons.find(
      (btn) => btn.querySelector('svg[data-testid="CloseIcon"]')
    );

    if (closeButton) {
      fireEvent.click(closeButton);
    }

    expect(defaultProps.onClose).toHaveBeenCalled();
  });

  it('calls onClose when Cancel button is clicked', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /cancel/i })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole('button', { name: /cancel/i }));

    expect(defaultProps.onClose).toHaveBeenCalled();
  });
});

describe('HITLApprovalDialog — Dialog Not Open', () => {
  it('does not fetch approval when dialog is not open', () => {
    renderDialog({ open: false });

    expect(mocks.mockGetExecutionHITLStatus).not.toHaveBeenCalled();
  });
});

describe('HITLApprovalDialog — Empty Execution ID', () => {
  it('does not fetch approval when executionId is empty', () => {
    renderDialog({ executionId: '' });

    expect(mocks.mockGetExecutionHITLStatus).not.toHaveBeenCalled();
  });
});
