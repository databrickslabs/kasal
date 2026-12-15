import React from 'react';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
const load = vi.hoisted(() => vi.fn());
vi.mock('../utils/fullMessageContent', () => ({ loadFullMessageContent: load }));
import { TruncatedContentNotice } from './TruncatedContentNotice';

const message = { id: 'm', type: 'result' as const, content: 'start', timestamp: new Date() };

it('renders nothing for a whole message', () => {
  const { container } = render(<TruncatedContentNotice message={message} />);
  expect(container).toBeEmptyDOMElement();
});

it('offers the full result and retries after a failed read', async () => {
  load.mockRejectedValueOnce(new Error('offline')).mockResolvedValueOnce('whole');
  render(<TruncatedContentNotice message={{ ...message, contentTruncated: true, contentLength: 2_064_831 }} />);
  expect(screen.getByText(/2\.1 M characters/)).toBeInTheDocument();
  fireEvent.click(screen.getByRole('button', { name: 'Show full result' }));
  await waitFor(() => expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument());
  fireEvent.click(screen.getByRole('button', { name: 'Retry' }));
  await waitFor(() => expect(load).toHaveBeenCalledTimes(2));
});
