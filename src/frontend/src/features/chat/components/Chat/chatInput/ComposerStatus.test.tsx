import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { useExecutionStore } from '../../../store/executionStore';
import { HeldConversationRow, SendingStatus } from './ComposerStatus';

beforeEach(() => {
  useExecutionStore.setState({ heldConversation: null, skipContinuation: false });
});

describe('HeldConversationRow', () => {
  it('renders nothing while no conversation is held', () => {
    const { container } = render(<HeldConversationRow onLeft={vi.fn()} />);
    expect(container).toBeEmptyDOMElement();
  });

  it('leaving releases the conversation, sends the next turn to the router and hands focus back', () => {
    useExecutionStore.setState({ heldConversation: 'Travel planner' });
    const onLeft = vi.fn();
    render(<HeldConversationRow onLeft={onLeft} />);
    fireEvent.click(screen.getByLabelText('Stop continuing Travel planner'));
    expect(useExecutionStore.getState().heldConversation).toBeNull();
    expect(useExecutionStore.getState().skipContinuation).toBe(true);
    expect(onLeft).toHaveBeenCalled();
  });
});

describe('SendingStatus', () => {
  it('says the new message waits when there is a draft, and offers Cancel', () => {
    const onCancel = vi.fn();
    render(<SendingStatus hasDraft onCancel={onCancel} />);
    expect(screen.getByRole('status')).toHaveTextContent('This one stays here until it has gone.');
    fireEvent.click(screen.getByText('Cancel'));
    expect(onCancel).toHaveBeenCalled();
  });

  it('says the last message is sending, with no Cancel when it cannot be stopped', () => {
    render(<SendingStatus hasDraft={false} />);
    expect(screen.getByRole('status')).toHaveTextContent('Sending your last message…');
    expect(screen.queryByText('Cancel')).toBeNull();
  });
});
