/**
 * Unit tests for ChatInput: run/generation status, pending run mode, the "+"
 * menu (memory mode, placement, Tools & MCP), prefill and the rotating placeholder.
 *
 * Shared props and helpers live in ChatInput.testUtils.ts.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, act, waitFor } from '@testing-library/react';
import ChatInput from './ChatInput';
import { MCPService } from '../../../../api/tools/MCPService';
import { useExecutionStore } from '../../store/executionStore';
import { baseProps, ta, openMenu } from './ChatInput.testUtils';

vi.mock('../../api/knowledge', () => ({
  uploadKnowledgeFile: vi.fn(),
  forgetKnowledgeFile: vi.fn().mockResolvedValue(true),
}));

beforeEach(() => {
  vi.clearAllMocks();
  useExecutionStore.setState({ selectedMcpServers: [] });
});

describe('ChatInput — run / generation status (inline, replaces top banner)', () => {
  it('replaces Send with Stop while executing, even while the input is disabled', async () => {
    let finish!: () => void;
    const onStop = vi.fn(() => new Promise<void>(resolve => { finish = resolve; }));
    render(<ChatInput {...baseProps} disabled isExecuting onStopExecution={onStop} />);
    const stop = screen.getByRole('button', { name: 'Stop execution' });
    expect(stop).toBeEnabled();
    expect(screen.queryByRole('button', { name: 'Send message' })).not.toBeInTheDocument();
    fireEvent.click(stop);
    fireEvent.click(stop);
    expect(onStop).toHaveBeenCalledOnce();
    expect(screen.getByRole('button', { name: 'Stopping execution' })).toBeDisabled();
    finish();
    await waitFor(() => expect(screen.getByRole('button', { name: 'Stop execution' })).toBeEnabled());
  });

  it('shows a disabled (busy) send button while generating — no Stop, no text', () => {
    render(<ChatInput {...baseProps} isGenerating />);
    expect(screen.queryByText('Generating…')).not.toBeInTheDocument();
    // Generating keeps the Send button (busy/disabled), not the Stop button.
    expect(screen.getByRole('button', { name: 'Send message' })).toBeDisabled();
    expect(screen.queryByRole('button', { name: 'Stop execution' })).not.toBeInTheDocument();
  });

  it('falls back to the Send button when executing without a stop handler', () => {
    render(<ChatInput {...baseProps} isExecuting />);
    expect(screen.queryByRole('button', { name: 'Stop execution' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Send message' })).toBeInTheDocument();
  });

  it('shows no Stop control when idle', () => {
    render(<ChatInput {...baseProps} />);
    expect(screen.queryByRole('button', { name: 'Stop execution' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Send message' })).toBeInTheDocument();
  });
});

describe('ChatInput — pending run mode (loaded catalog crew/flow)', () => {
  it('with a pendingRunLabel + empty input: the submit button is enabled and clicking it runs (not sends)', () => {
    const onSend = vi.fn();
    const onRunPending = vi.fn();
    render(
      <ChatInput
        {...baseProps}
        onSend={onSend}
        pendingRunLabel="My Crew"
        onRunPending={onRunPending}
      />,
    );
    // In run mode the button is labelled "Run <label>" and is enabled.
    const runBtn = screen.getByRole('button', { name: 'Run My Crew' });
    expect(runBtn).not.toBeDisabled();
    expect(runBtn.getAttribute('title')).toBe('Run “My Crew”');
    fireEvent.click(runBtn);
    expect(onRunPending).toHaveBeenCalledTimes(1);
    expect(onSend).not.toHaveBeenCalled();
  });

  it('with text typed (pendingRunLabel set): clicking sends normally and does NOT run', () => {
    const onSend = vi.fn();
    const onRunPending = vi.fn();
    render(
      <ChatInput
        {...baseProps}
        onSend={onSend}
        pendingRunLabel="My Crew"
        onRunPending={onRunPending}
      />,
    );
    fireEvent.change(ta(), { target: { value: 'hello there' } });
    // Typing leaves run mode → the button is the normal Send button.
    fireEvent.click(screen.getByRole('button', { name: 'Send message' }));
    expect(onSend).toHaveBeenCalledWith('hello there');
    expect(onRunPending).not.toHaveBeenCalled();
  });

  it('with no pendingRunLabel + empty input: the submit button stays disabled', () => {
    render(<ChatInput {...baseProps} />);
    expect(screen.getByRole('button', { name: 'Send message' })).toBeDisabled();
  });
});

describe('ChatInput — memory mode (inside the "+" menu)', () => {
  it('shows the active memory mode as the row value', () => {
    render(<ChatInput {...baseProps} memoryEnabled />);
    openMenu();
    expect(screen.getByLabelText('Memory')).toHaveTextContent('Teamspace memory');
  });

  it('shows Session memory when disabled', () => {
    render(<ChatInput {...baseProps} memoryEnabled={false} />);
    openMenu();
    expect(screen.getByLabelText('Memory')).toHaveTextContent('Session memory');
  });

  it('picking the other option flips memoryEnabled', () => {
    const onMemoryEnabledChange = vi.fn();
    render(<ChatInput {...baseProps} memoryEnabled onMemoryEnabledChange={onMemoryEnabledChange} />);
    openMenu();
    fireEvent.click(screen.getByLabelText('Memory'));
    fireEvent.click(screen.getByText('Session memory'));
    expect(onMemoryEnabledChange).toHaveBeenLastCalledWith(false);
  });
});

describe('ChatInput — the "+" menu opens upward by default', () => {
  it('uses the slide-up animation, like the other popovers', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    const popover = document.querySelector('.kasal-popover') as HTMLElement;
    expect(popover.className).toContain('animate-slide-up');
    expect(popover.className).not.toContain('animate-slide-down');
  });
});

describe('ChatInput — composer menu', () => {
  it('has no retired answer modes', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    expect(screen.queryByLabelText('Answer mode')).not.toBeInTheDocument();
    expect(screen.queryByText('Research')).not.toBeInTheDocument();
    expect(screen.queryByText('Deep Research')).not.toBeInTheDocument();
    expect(screen.getByLabelText('Memory')).toBeInTheDocument();
  });

  it('positions the menu with position:fixed so it escapes overflow-hidden containers', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    const popover = document.querySelector('.kasal-popover') as HTMLElement;
    expect(popover.style.position).toBe('fixed');
  });
});

describe('ChatInput — "+" menu placement (flips with the input position)', () => {
  it('flips DOWN (slide-down) when menuPlacement="down"', () => {
    render(<ChatInput {...baseProps} menuPlacement="down" />);
    openMenu();
    const popover = document.querySelector('.kasal-popover') as HTMLElement;
    expect(popover.className).toContain('animate-slide-down');
  });
});

describe('ChatInput — Tools & MCP (inline inside the "+" menu)', () => {
  it('expanding the Tools row renders the MCP list inline (no nested popover)', async () => {
    const servers = vi.spyOn(MCPService.getInstance(), 'getMcpServers').mockResolvedValue({ servers: [], count: 0 });
    render(<ChatInput {...baseProps} />);
    openMenu();
    fireEvent.click(screen.getByLabelText('Tools & MCP'));
    const mcp = screen.getByRole('menu', { name: 'MCP picker' });
    expect(mcp).toBeInTheDocument();
    // Inline: statically positioned inside the menu, so overflow-hidden
    // cannot clip it (the invisible-MCP bug).
    expect((mcp as HTMLElement).className).not.toContain('absolute');
    await act(async () => {});
    expect(servers).toHaveBeenCalled();
    servers.mockRestore();
  });
});

describe('ChatInput — prefill (empty-state suggestion chips)', () => {
  it('drops prefill text into the composer without sending', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} prefill={{ text: 'Research [topic]', nonce: 1 }} />);
    expect(ta().value).toBe('Research [topic]');
    expect(onSend).not.toHaveBeenCalled();
  });

  it('re-applies when the nonce changes (re-picking a chip)', () => {
    const { rerender } = render(<ChatInput {...baseProps} prefill={{ text: 'first', nonce: 1 }} />);
    expect(ta().value).toBe('first');
    // User clears it, then picks another chip → new nonce re-applies.
    fireEvent.change(ta(), { target: { value: '' } });
    rerender(<ChatInput {...baseProps} prefill={{ text: 'second', nonce: 2 }} />);
    expect(ta().value).toBe('second');
  });

  it('does not re-apply the same nonce after the user edits', () => {
    const { rerender } = render(<ChatInput {...baseProps} prefill={{ text: 'seed', nonce: 5 }} />);
    expect(ta().value).toBe('seed');
    fireEvent.change(ta(), { target: { value: 'my own text' } });
    // A re-render with the SAME nonce must not clobber the user's edit.
    rerender(<ChatInput {...baseProps} prefill={{ text: 'seed', nonce: 5 }} />);
    expect(ta().value).toBe('my own text');
  });
});

describe('ChatInput — rotating landing placeholder (advertises deliverables)', () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  const box = () => screen.getByRole('textbox') as HTMLTextAreaElement;
  const ph = () => box().getAttribute('placeholder') || '';

  it('rotates deliverable hints on the landing composer, dashboard first', () => {
    vi.useFakeTimers();
    render(<ChatInput {...baseProps} isLanding />);
    expect(ph()).toMatch(/dashboard/i);
    act(() => { vi.advanceTimersByTime(3300); });
    expect(ph()).toMatch(/presentation/i);
  });

  it('freezes to the base placeholder on focus and does not rotate', () => {
    vi.useFakeTimers();
    render(<ChatInput {...baseProps} isLanding />);
    act(() => { fireEvent.focus(box()); });
    expect(ph()).toBe('Ask a question...');
    act(() => { vi.advanceTimersByTime(3300); });
    expect(ph()).toBe('Ask a question...');
  });

  it('does not rotate in the conversation composer (no isLanding)', () => {
    vi.useFakeTimers();
    render(<ChatInput {...baseProps} />);
    expect(ph()).toBe('Ask a question...');
    act(() => { vi.advanceTimersByTime(3300); });
    expect(ph()).toBe('Ask a question...');
  });

  it('stays on a single static hint when reduced motion is preferred', () => {
    const original = window.matchMedia;
    window.matchMedia = vi.fn().mockReturnValue({
      matches: true,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    }) as unknown as typeof window.matchMedia;
    vi.useFakeTimers();
    render(<ChatInput {...baseProps} isLanding />);
    expect(ph()).toMatch(/dashboard/i);
    act(() => { vi.advanceTimersByTime(3300); });
    expect(ph()).toMatch(/dashboard/i); // unchanged — no rotation
    window.matchMedia = original;
  });
});
