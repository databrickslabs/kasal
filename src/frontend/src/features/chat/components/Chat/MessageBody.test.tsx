import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import MessageBody from './MessageBody';

const getFull = vi.fn();
vi.mock('../../persistence/sessionApi', () => ({
  getFullSessionMessage: (id: string) => getFull(id),
}));

vi.mock('./MessageContent', () => ({
  default: ({ content }: { content: string }) => <div data-testid="body">{content}</div>,
}));

beforeEach(() => {
  getFull.mockReset();
});

describe('MessageBody', () => {
  it('shows a truncated preview with its true size and a show-full action', () => {
    render(
      <MessageBody messageId="m1" content="preview…" streaming={false} truncated contentLength={250000} />,
    );

    expect(screen.getByTestId('body').textContent).toBe('preview…');
    expect(screen.getByText(/250,000 characters/)).toBeTruthy();
    expect(getFull).not.toHaveBeenCalled();
  });

  it('fetches the full body only when asked, and then shows it', async () => {
    getFull.mockResolvedValue({ id: 'm1', content: 'the full body' });
    render(
      <MessageBody messageId="m1" content="preview…" streaming={false} truncated contentLength={250000} />,
    );

    fireEvent.click(screen.getByRole('button', { name: 'Show full message' }));

    await waitFor(() => expect(screen.getByTestId('body').textContent).toBe('the full body'));
    expect(getFull).toHaveBeenCalledWith('m1');
    expect(screen.queryByRole('button', { name: 'Show full message' })).toBeNull();
  });

  it('keeps the preview and reports the error when the full read fails', async () => {
    getFull.mockRejectedValue(new Error('offline'));
    render(<MessageBody messageId="m2" content="preview…" streaming={false} truncated />);

    fireEvent.click(screen.getByRole('button', { name: 'Show full message' }));

    await waitFor(() => expect(screen.getByRole('alert').textContent).toBe('offline'));
    expect(screen.getByTestId('body').textContent).toBe('preview…');
  });

  it('does not draw a message body over the size limit until asked', () => {
    const huge = 'x'.repeat(250_000);
    render(<MessageBody messageId="m4" content={huge} streaming={false} />);
    expect(screen.queryByTestId('body')).toBeNull();
    fireEvent.click(screen.getByRole('button', { name: 'Show' }));
    expect(screen.getByTestId('body').textContent).toBe(huge);
  });

  it('renders a whole message without any action', () => {
    render(<MessageBody messageId="m3" content="short" streaming={false} />);
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('shows the uncapped step text when the full message carries one', async () => {
    getFull.mockResolvedValue({ id: 'm5', content: 'capped', fullContent: 'the uncapped step text' });
    render(<MessageBody messageId="m5" content="capped" streaming={false} truncated />);
    fireEvent.click(screen.getByRole('button', { name: 'Show full message' }));
    await waitFor(() => expect(screen.getByTestId('body').textContent).toBe('the uncapped step text'));
  });
});
