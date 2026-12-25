import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, fireEvent, render, renderHook, screen } from '@testing-library/react';
import ChatInput from '../ChatInput';
import { improveChatPrompt } from '../../../api/prompt';
import { useImprovePrompt, useStopExecution } from './useComposerActions';

vi.mock('../../../api/prompt', () => ({ improveChatPrompt: vi.fn() }));
vi.mock('../../../api/knowledge', () => ({
  uploadKnowledgeFile: vi.fn(),
  forgetKnowledgeFile: vi.fn().mockResolvedValue(true),
}));
const mockImprove = vi.mocked(improveChatPrompt);

const baseProps = { onSend: vi.fn(), models: [], selectedModel: 'm1', onModelChange: vi.fn() };
const box = () => screen.getByPlaceholderText('Ask a question...') as HTMLTextAreaElement;
const improveButton = () => screen.getByLabelText('Improve prompt') as HTMLButtonElement;

/** A rewrite the test resolves when it chooses. */
function deferredRewrite() {
  let resolve: (text: string) => void = () => {};
  mockImprove.mockReturnValueOnce(new Promise<string>((r) => { resolve = r; }));
  return (text: string) => act(async () => { resolve(text); });
}

beforeEach(() => {
  mockImprove.mockReset();
});

describe('improve prompt (the sparkle button)', () => {
  it('rewrites the typed request in place, without sending it', async () => {
    const finish = deferredRewrite();
    render(<ChatInput {...baseProps} />);
    fireEvent.change(box(), { target: { value: 'sales' } });
    fireEvent.click(improveButton());
    expect(mockImprove).toHaveBeenCalledWith('sales', 'm1');
    // Busy while the rewrite runs: a second click cannot start another.
    expect(improveButton().disabled).toBe(true);
    await finish('Summarise last quarter’s sales by region.');
    expect(box().value).toBe('Summarise last quarter’s sales by region.');
    expect(improveButton().disabled).toBe(false);
    expect(baseProps.onSend).not.toHaveBeenCalled();
  });

  // Regression: the textarea stays editable while the rewrite runs, and the
  // rewrite used to replace whatever the user had typed in the meantime.
  it('keeps what the user typed while the rewrite ran', async () => {
    const finish = deferredRewrite();
    render(<ChatInput {...baseProps} />);
    fireEvent.change(box(), { target: { value: 'sales' } });
    fireEvent.click(improveButton());
    fireEvent.change(box(), { target: { value: 'sales for EMEA only' } });
    await finish('A rewrite of the old text.');
    expect(box().value).toBe('sales for EMEA only');
  });

  it('leaves the text alone when the rewrite comes back empty', async () => {
    const finish = deferredRewrite();
    render(<ChatInput {...baseProps} />);
    fireEvent.change(box(), { target: { value: 'sales' } });
    fireEvent.click(improveButton());
    await finish('');
    expect(box().value).toBe('sales');
  });

  it('is unavailable for an empty box, a slash command, or a disabled composer', () => {
    const { rerender } = render(<ChatInput {...baseProps} />);
    expect(improveButton().disabled).toBe(true);
    fireEvent.change(box(), { target: { value: '/clear' } });
    expect(improveButton().disabled).toBe(true);
    fireEvent.click(improveButton());
    fireEvent.change(box(), { target: { value: 'sales' } });
    rerender(<ChatInput {...baseProps} disabled />);
    expect(improveButton().disabled).toBe(true);
    expect(mockImprove).not.toHaveBeenCalled();
  });
});

describe('useStopExecution', () => {
  it('stops once: a second call while stopping does nothing', async () => {
    let release: () => void = () => {};
    const onStop = vi.fn(() => new Promise<void>((r) => { release = r; }));
    const { result } = renderHook(() => useStopExecution(onStop));
    act(() => { void result.current.stop(); });
    expect(result.current.isStopping).toBe(true);
    act(() => { void result.current.stop(); });
    expect(onStop).toHaveBeenCalledTimes(1);
    await act(async () => { release(); });
    expect(result.current.isStopping).toBe(false);
  });

  it('does nothing without a stop handler', async () => {
    const { result } = renderHook(() => useStopExecution(undefined));
    await act(async () => { await result.current.stop(); });
    expect(result.current.isStopping).toBe(false);
  });
});

describe('useImprovePrompt', () => {
  it('does nothing when called with nothing to improve', async () => {
    const setValue = vi.fn();
    const { result } = renderHook(() => useImprovePrompt({
      value: '  ', valueRef: { current: '  ' }, setValue, selectedModel: 'm1', disabled: false, inputRef: { current: null },
    }));
    expect(result.current.canImprove).toBe(false);
    await act(async () => { await result.current.improve(); });
    expect(mockImprove).not.toHaveBeenCalled();
    expect(setValue).not.toHaveBeenCalled();
  });
});
