import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import ChatMessageComponent from './ChatMessage';
import type { ChatMessage } from '../../types/chat';

const hydrateMessage = vi.fn();
const getFull = vi.fn();

vi.mock('../../store/executionStore', () => ({
  useExecutionStore: Object.assign(vi.fn(() => false), { getState: () => ({}) }),
}));
vi.mock('../../../../app/sessions/sessionStore', () => ({
  useSessionStore: Object.assign(vi.fn(() => undefined), { getState: () => ({ hydrateMessage }) }),
}));
vi.mock('../../persistence/sessionApi', () => ({
  getFullSessionMessage: (id: string) => getFull(id),
}));
vi.mock('./A2uiSurface', () => ({
  default: () => <div data-testid="surface" />,
}));

/**
 * A session list leaves a large result out of each message (a stub with its
 * size). The card shows a collapsed placeholder; "Show" reads the full message
 * and swaps it in, after which the surface draws without a second click.
 */
const stub: ChatMessage = {
  id: 'm1',
  role: 'assistant',
  content: '',
  timestamp: new Date(),
  resultType: 'a2ui',
  executionId: 'job-1',
  resultTruncated: true,
  resultLength: 1_200_000,
};
// Big enough that OversizedBody would hold it behind its own "Show".
const bigSurface = { surfaceKind: 'document', root: 'r', components: [{ id: 'r', component: 'Text', text: 'x'.repeat(250_000) }] };

beforeEach(() => {
  hydrateMessage.mockReset();
  getFull.mockReset();
});

describe('ChatMessage — a result left out of the session list', () => {
  it('shows a collapsed placeholder with the size, and fetches nothing', () => {
    render(<ChatMessageComponent message={stub} />);
    expect(screen.getByText(/1\.2 MB/)).toBeInTheDocument();
    expect(screen.queryByTestId('surface')).not.toBeInTheDocument();
    expect(getFull).not.toHaveBeenCalled();
  });

  it('"Show" reads the full message, swaps it in, and the surface draws open', async () => {
    const full = { ...stub, resultTruncated: undefined, resultData: bigSurface };
    getFull.mockResolvedValue(full);
    const { rerender } = render(<ChatMessageComponent message={stub} />);

    fireEvent.click(screen.getByRole('button', { name: 'Show' }));

    await waitFor(() => expect(hydrateMessage).toHaveBeenCalledWith(full));
    expect(getFull).toHaveBeenCalledWith('m1');
    // The store now holds the full message.
    rerender(<ChatMessageComponent message={full} />);
    expect(screen.getByTestId('surface')).toBeInTheDocument();
  });

  it('reports a failed read and keeps the placeholder', async () => {
    getFull.mockRejectedValue(new Error('offline'));
    render(<ChatMessageComponent message={stub} />);
    fireEvent.click(screen.getByRole('button', { name: 'Show' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('offline'));
    expect(hydrateMessage).not.toHaveBeenCalled();
    expect(screen.getByRole('button', { name: 'Show' })).toBeInTheDocument();
  });
});
