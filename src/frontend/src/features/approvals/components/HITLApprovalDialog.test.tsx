/**
 * Unit tests for HITLApprovalDialog component: loading, what the dialog shows,
 * the full-screen output and the "already decided" dismissal.
 *
 * Approve / reject flows live in HITLApprovalDialog.actions.test.tsx and error
 * handling / closing in HITLApprovalDialog.errors.test.tsx; shared fixtures in
 * HITLApprovalDialog.testUtils.tsx.
 */
import { screen, fireEvent, waitFor } from '@testing-library/react';
import { vi, describe, it, expect } from 'vitest';

import { HITLApprovalStatus, HITLApprovalResponse } from '../../../api/execution/HITLService';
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

/** A status request that resolves (with nothing pending) only after a second. */
const givenSlowStatus = () =>
  mocks.mockGetExecutionHITLStatus.mockImplementation(
    () => new Promise((resolve) => setTimeout(() => resolve(createMockExecutionStatus()), 1000))
  );

setupHITLTestLifecycle();

describe('HITLApprovalDialog — Loading State', () => {
  it('shows loading indicator while fetching approval', async () => {
    givenSlowStatus();
    renderDialog();

    expect(screen.getByRole('progressbar')).toBeInTheDocument();
    expect(screen.getByText('Loading approval details...')).toBeInTheDocument();
  });

  it('shows close button during loading', async () => {
    givenSlowStatus();
    renderDialog();

    expect(screen.getByRole('button', { name: /^close$/i })).toBeInTheDocument();
  });
});

describe('HITLApprovalDialog — Lazy-loaded output', () => {
  it('fetches the full previous_crew_output on demand when status omits it', async () => {
    // Status omits the heavy output and flags that it exists.
    givenPending({
      previous_crew_output: null,
      has_previous_crew_output: true,
      previous_crew_output_size: 900_000,
    });
    mocks.mockGetApproval.mockResolvedValue(
      createMockApproval({ previous_crew_output: 'LAZY-LOADED OUTPUT BODY' })
    );

    renderDialog();

    // The dialog lazy-loads via getApproval(id), not from the status blob.
    await waitFor(() => expect(mocks.mockGetApproval).toHaveBeenCalledWith(1, 'ui'));
    await waitFor(() =>
      expect(screen.getByText(/LAZY-LOADED OUTPUT BODY/)).toBeInTheDocument()
    );
  });

  it('does not call getApproval when there is no output to load', async () => {
    givenPending({
      previous_crew_output: null,
      has_previous_crew_output: false,
    });

    renderDialog();

    await waitFor(() => expect(mocks.mockGetExecutionHITLStatus).toHaveBeenCalled());
    expect(mocks.mockGetApproval).not.toHaveBeenCalled();
  });
});

describe('HITLApprovalDialog — Dialog Title', () => {
  it('shows "Human Approval Required" as default title', async () => {
    givenPending();
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Human Approval Required')).toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — Approval Details Display', () => {
  it('displays approval message from gate config', async () => {
    givenPending({ gate_config: { message: 'Custom approval message' } });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Custom approval message')).toBeInTheDocument();
    });
  });

  it('displays default message when gate_config.message is not set', async () => {
    givenPending({ gate_config: {} });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Approval Required')).toBeInTheDocument();
    });
  });

  it('displays previous crew name', async () => {
    givenPending({ previous_crew_name: 'Data Analysis Crew' });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText(/Waiting after:/)).toBeInTheDocument();
      expect(screen.getByText('Data Analysis Crew')).toBeInTheDocument();
    });
  });

  it('displays previous crew output', async () => {
    givenPending({ previous_crew_output: 'The analysis results are complete.' });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Previous Crew Output:')).toBeInTheDocument();
      expect(screen.getByText('The analysis results are complete.')).toBeInTheDocument();
    });
  });

  it('displays status chip', async () => {
    givenPending({ status: HITLApprovalStatus.PENDING });
    renderDialog();

    await waitFor(() => {
      // Humanised: the raw enum value ("pending") told the user nothing.
      expect(screen.getByText('Awaiting your decision')).toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — Approval Details Display: expiry', () => {
  it('displays time remaining chip', async () => {
    givenPending({
      expires_at: new Date(Date.now() + 2 * 60 * 60 * 1000).toISOString(), // 2 hours
    });
    renderDialog();

    await waitFor(() => {
      // Check for time remaining pattern
      expect(screen.getByText(/remaining/)).toBeInTheDocument();
    });
  });

  it('shows "Expired" when approval is expired', async () => {
    givenPending({
      expires_at: new Date(Date.now() - 1000).toISOString(), // 1 second ago
      is_expired: true,
    });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('Expired')).toBeInTheDocument();
    });
  });

  it('shows "No expiry" when expires_at is null', async () => {
    givenPending({ expires_at: null });
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText('No expiry')).toBeInTheDocument();
    });
  });

  it('formats time remaining in days when over 24h', async () => {
    givenPending({ expires_at: new Date(Date.now() + 49 * 60 * 60 * 1000).toISOString() });
    renderDialog();
    await waitFor(() => {
      expect(screen.getByText(/\d+d \d+h remaining/)).toBeInTheDocument();
    });
  });

  it('formats time remaining in minutes when under an hour', async () => {
    givenPending({ expires_at: new Date(Date.now() + 30 * 60 * 1000).toISOString() });
    renderDialog();
    await waitFor(() => {
      expect(screen.getByText(/^\d+m remaining$/)).toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — Full-screen output', () => {
  it('opens the crew output in a full-screen dialog', async () => {
    givenPending({ previous_crew_output: 'Full screen this output' });
    renderDialog();

    const expandBtn = await screen.findByRole('button', {
      name: /view output full screen/i,
    });
    fireEvent.click(expandBtn);

    // Full-screen dialog opens with a dedicated close control.
    await waitFor(() => {
      expect(
        screen.getByRole('button', { name: /close full screen/i })
      ).toBeInTheDocument();
    });
    // Output now rendered in both the inline preview and the full-screen view.
    expect(screen.getAllByText('Full screen this output').length).toBeGreaterThanOrEqual(2);
  });

  it('opens and closes the full-screen crew output (icon + footer)', async () => {
    givenPending({ previous_crew_output: 'FS content' });
    renderDialog();
    // Open, then close via the title-bar X (icon button).
    fireEvent.click(await screen.findByRole('button', { name: /view output full screen/i }));
    fireEvent.click(await screen.findByRole('button', { name: /close full screen/i }));
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: /close full screen/i })
      ).not.toBeInTheDocument();
    });
    // Reopen, then close via the footer "Close" button.
    fireEvent.click(screen.getByRole('button', { name: /view output full screen/i }));
    await screen.findByRole('button', { name: /close full screen/i });
    const footerClose = screen.getAllByRole('button', { name: /^close$/i }).slice(-1)[0];
    fireEvent.click(footerClose);
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: /close full screen/i })
      ).not.toBeInTheDocument();
    });
  });

  it('closes the full-screen crew output on Escape', async () => {
    givenPending({ previous_crew_output: 'esc me' });
    renderDialog();
    fireEvent.click(await screen.findByRole('button', { name: /view output full screen/i }));
    const dialogs = await screen.findAllByRole('dialog');
    // Escape on the top-most (full-screen) dialog triggers its onClose.
    fireEvent.keyDown(dialogs[dialogs.length - 1], { key: 'Escape', code: 'Escape' });
    await waitFor(() => {
      expect(
        screen.queryByRole('button', { name: /close full screen/i })
      ).not.toBeInTheDocument();
    });
  });
});

describe('HITLApprovalDialog — No Pending Approval', () => {
  // A gate with nothing pending has ALREADY been decided — that is the normal
  // state right after approving, not an error. It used to raise a red alert
  // the user had to escape from, which read as "my approval failed" even
  // though the run had continued. It now dismisses itself.
  it('dismisses itself when the gate has already been decided', async () => {
    mocks.mockGetExecutionHITLStatus.mockResolvedValue(createMockExecutionStatus(null));
    renderDialog();

    await waitFor(() => {
      expect(defaultProps.onClose).toHaveBeenCalled();
    });
    expect(
      screen.queryByText(/Nothing is waiting for approval/i)
    ).not.toBeInTheDocument();
  });

  it('prefers onResolved over onClose when the parent supplies one', async () => {
    const onResolved = vi.fn();
    mocks.mockGetExecutionHITLStatus.mockResolvedValue(createMockExecutionStatus(null));
    renderDialog({ onResolved });

    await waitFor(() => {
      expect(onResolved).toHaveBeenCalled();
    });
    expect(defaultProps.onClose).not.toHaveBeenCalled();
  });

  it('does not dismiss on a fetch failure — that IS an error worth showing', async () => {
    mocks.mockGetExecutionHITLStatus.mockRejectedValue(new Error('network down'));
    renderDialog();

    await waitFor(() => {
      expect(screen.getByText(/network down/i)).toBeInTheDocument();
    });
    expect(defaultProps.onClose).not.toHaveBeenCalled();
  });

  it('never leaves the "already decided" state on screen as an error', async () => {
    mocks.mockGetExecutionHITLStatus.mockResolvedValue(createMockExecutionStatus(null));
    renderDialog();
    await waitFor(() => {
      expect(defaultProps.onClose).toHaveBeenCalled();
    });
    expect(screen.queryByText(/Nothing is waiting for approval/i)).not.toBeInTheDocument();
  });
});
