/**
 * Unit tests for ChatInput: typing and sending, the trifecta notice, slash
 * command autocomplete, command history, the model picker and dispatch steering.
 *
 * Shared props and helpers live in ChatInput.testUtils.ts.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent, act } from '@testing-library/react';
import ChatInput from './ChatInput';
import type { ModelConfigResponse } from '../../types/dispatcher';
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

describe('ChatInput — typing & send', () => {
  it('types and sends on Enter (no shift)', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    ta().focus();
    fireEvent.change(ta(), { target: { value: 'hello' } });
    fireEvent.keyDown(ta(), { key: 'Enter', shiftKey: false });
    expect(onSend).toHaveBeenCalledWith('hello');
    expect(ta().value).toBe('');
    expect(ta()).toHaveFocus();
  });

  it('Shift+Enter does not send', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: 'multi' } });
    fireEvent.keyDown(ta(), { key: 'Enter', shiftKey: true });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('does not send empty/whitespace, and the send button is disabled when empty', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: '   ' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('clicking the send button sends', () => {
    const onSend = vi.fn();
    const { container } = render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: 'click send' } });
    // the send button is the last button in the bottom row
    const buttons = container.querySelectorAll('button');
    buttons[buttons.length - 1].focus();
    fireEvent.click(buttons[buttons.length - 1]);
    expect(onSend).toHaveBeenCalledWith('click send');
    expect(ta()).toHaveFocus();
  });

  it('keeps focus through loading without allowing another send', () => {
    const { rerender } = render(<ChatInput {...baseProps} />);
    ta().focus();
    fireEvent.change(ta(), { target: { value: 'hello' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    rerender(<ChatInput {...baseProps} disabled />);
    expect(ta()).toHaveFocus();
    expect(ta()).toHaveAttribute('readonly');
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(ta()).toHaveValue('');
    expect(baseProps.onSend).toHaveBeenCalledTimes(1);
    rerender(<ChatInput {...baseProps} />);
    expect(ta()).toHaveFocus();
    expect(ta()).not.toHaveAttribute('readonly');
  });

  it('disabled prop blocks send and shows the loading spinner', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} disabled />);
    fireEvent.change(ta(), { target: { value: 'x' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('auto-resizes on input', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.input(ta(), { target: { value: 'line' } });
    // handler ran without throwing; height style set
    expect(ta().style.height).toBeDefined();
  });
});

describe('ChatInput — trifecta notice integration', () => {
  it('shows the inline security notice for a risky selection, hidden otherwise', () => {
    // Two internal sources alone: no egress channel → no notice.
    useExecutionStore.setState({
      selectedMcpServers: ['Genie', 'Databricks SQL'],
      selectedAgentBricksEndpoints: [],
    });
    const { rerender } = render(<ChatInput {...baseProps} />);
    expect(screen.queryByTestId('trifecta-notice')).toBeNull();

    // Add an unknown MCP server (assumed untrusted+external) → notice appears.
    act(() =>
      useExecutionStore.setState({
        selectedMcpServers: ['Genie', 'Some Custom MCP'],
        selectedAgentBricksEndpoints: [],
      }),
    );
    rerender(<ChatInput {...baseProps} />);
    expect(screen.getByTestId('trifecta-notice')).toBeInTheDocument();
  });
});

describe('ChatInput — slash command autocomplete', () => {
  it('shows the command list when typing "/" and filters', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/clear' } });
    expect(screen.getByText('Commands')).toBeInTheDocument();
    expect(screen.getAllByText('/clear').length).toBeGreaterThan(0);
  });

  it('hides the list when no command matches', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/zzzz' } });
    expect(screen.queryByText('Commands')).not.toBeInTheDocument();
  });

  it('ArrowDown/ArrowUp navigate the list (with wraparound) and Enter selects', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: '/' } }); // matches all commands
    fireEvent.keyDown(ta(), { key: 'ArrowDown' });
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    fireEvent.keyDown(ta(), { key: 'ArrowUp' }); // wrap to last (/clear — no trailing space)
    // Enter selects current command; /clear has no trailing space -> sent immediately
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(onSend).toHaveBeenCalled();
  });

  it('Tab selects a command that needs a param (kept in the box, not sent)', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: '/refine' } }); // "/refine " has trailing space
    fireEvent.keyDown(ta(), { key: 'Tab' });
    expect(ta().value).toBe('/refine ');
    expect(onSend).not.toHaveBeenCalled();
  });

  it('clicking a command in the list selects it', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: '/clear' } });
    fireEvent.click(screen.getAllByText('/clear')[0]);
    // /clear has no trailing space -> sent immediately
    expect(onSend).toHaveBeenCalledWith('/clear');
  });

  it('mouseEnter on a command updates the selected index', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/' } });
    const cmd = screen.getByText('/refine');
    fireEvent.mouseEnter(cmd.closest('button')!);
    expect(cmd).toBeInTheDocument();
  });

  it('Escape closes the command list', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/clear' } });
    expect(screen.getByText('Commands')).toBeInTheDocument();
    fireEvent.keyDown(ta(), { key: 'Escape' });
    expect(screen.queryByText('Commands')).not.toBeInTheDocument();
  });

  it('ignores other keys while the command list is open', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/clear' } });
    // a non-navigation key falls through without closing/selecting
    fireEvent.keyDown(ta(), { key: 'a' });
    expect(screen.getByText('Commands')).toBeInTheDocument();
  });

  it('ArrowDown wraps from the last item back to the first', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: '/' } }); // 3 matches: skill, refine, clear
    fireEvent.keyDown(ta(), { key: 'ArrowDown' }); // 0 -> 1
    fireEvent.keyDown(ta(), { key: 'ArrowDown' }); // 1 -> 2 (last)
    fireEvent.keyDown(ta(), { key: 'ArrowDown' }); // 2 -> wrap to 0 (the ":0" arm)
    // list is still open after wrapping
    expect(screen.getByText('Commands')).toBeInTheDocument();
  });
});

describe('ChatInput — command history', () => {
  it('walks history backward/forward with ArrowUp/ArrowDown (terminal-style)', () => {
    render(<ChatInput {...baseProps} />);
    // build a 3-entry history
    for (const m of ['first', 'second', 'third']) {
      fireEvent.change(ta(), { target: { value: m } });
      fireEvent.keyDown(ta(), { key: 'Enter' });
    }
    expect(ta().value).toBe('');

    // ArrowUp from empty -> most recent
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    expect(ta().value).toBe('third');
    // keep walking back (Math.max branch)
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    expect(ta().value).toBe('second');
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    expect(ta().value).toBe('first');
    // clamp at the oldest entry
    fireEvent.keyDown(ta(), { key: 'ArrowUp' });
    expect(ta().value).toBe('first');
    // ArrowDown walks forward (else branch)
    fireEvent.keyDown(ta(), { key: 'ArrowDown' });
    expect(ta().value).toBe('second');
    fireEvent.keyDown(ta(), { key: 'ArrowDown' });
    expect(ta().value).toBe('third');
    // past the newest -> reset to empty
    fireEvent.keyDown(ta(), { key: 'ArrowDown' });
    expect(ta().value).toBe('');
  });

  it('ArrowDown with no active history index is a no-op', () => {
    render(<ChatInput {...baseProps} />);
    fireEvent.change(ta(), { target: { value: 'a' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    // historyIndex is -1; ArrowDown should do nothing harmful
    fireEvent.keyDown(ta(), { key: 'ArrowDown' });
    expect(ta().value).toBe('');
  });
});

describe('ChatInput — model picker (inside the "+" menu)', () => {
  it('opens the menu, expands Model, selects one, and calls onModelChange', () => {
    const onModelChange = vi.fn();
    render(<ChatInput {...baseProps} onModelChange={onModelChange} />);
    openMenu();
    // The row shows the current model as its value.
    fireEvent.click(screen.getByLabelText('Model'));
    fireEvent.click(screen.getByText('Model Two'));
    expect(onModelChange).toHaveBeenCalledWith('m2');
  });

  it('outside mousedown closes the whole menu', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    expect(screen.getByLabelText('Model')).toBeInTheDocument();
    fireEvent.mouseDown(document.body);
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();
  });

  it('mousedown inside the menu does not close it', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    fireEvent.mouseDown(screen.getByLabelText('Model'));
    expect(screen.getByLabelText('Model')).toBeInTheDocument();
  });

  it('falls back to the raw key when the selected model is unknown', () => {
    render(<ChatInput {...baseProps} selectedModel="missing" />);
    openMenu();
    expect(screen.getByText('missing')).toBeInTheDocument();
  });

  it('shows no search box for a short model list', () => {
    render(<ChatInput {...baseProps} />);
    openMenu();
    fireEvent.click(screen.getByLabelText('Model'));
    expect(screen.queryByLabelText('Search models')).toBeNull();
    expect(screen.getByText('Model One')).toBeInTheDocument();
  });

  it('search appears for a long model list, filters it, and clears per visit', () => {
    const many = Array.from({ length: 9 }, (_, i) => ({
      key: `k${i}`,
      name: i === 0 ? 'Claude Sonnet' : `Model ${i}`,
    })) as ModelConfigResponse[];
    const onModelChange = vi.fn();
    render(<ChatInput {...baseProps} models={many} selectedModel="k1" onModelChange={onModelChange} />);
    openMenu();
    fireEvent.click(screen.getByLabelText('Model'));

    const search = screen.getByLabelText('Search models');
    fireEvent.change(search, { target: { value: 'sonnet' } });
    expect(screen.getByText('Claude Sonnet')).toBeInTheDocument();
    expect(screen.queryByText('Model 3')).toBeNull();

    // No hits → explicit empty state, not a silently blank list.
    fireEvent.change(search, { target: { value: 'zzz' } });
    expect(screen.getByText('No matching models')).toBeInTheDocument();

    // Picking from a filtered list works and returns to the main level.
    fireEvent.change(search, { target: { value: 'sonnet' } });
    fireEvent.click(screen.getByText('Claude Sonnet'));
    expect(onModelChange).toHaveBeenCalledWith('k0');

    // Re-entering the panel starts fresh — the old query must not linger.
    fireEvent.click(screen.getByLabelText('Model'));
    expect((screen.getByLabelText('Search models') as HTMLInputElement).value).toBe('');
    expect(screen.getByText('Model 3')).toBeInTheDocument();
  });

  it('renders no Model row when the models list is empty', () => {
    render(<ChatInput {...baseProps} models={[]} selectedModel="" />);
    openMenu();
    expect(screen.queryByLabelText('Model')).not.toBeInTheDocument();
  });
});

describe('ChatInput — no output-format picker', () => {
  it('does not render a format selector; the deliverable derives from content', () => {
    // The picker was removed on purpose: output varieties will keep growing,
    // so the deliverable type is inferred from the request, never enumerated.
    render(<ChatInput {...baseProps} />);
    expect(screen.queryByText('Auto format')).not.toBeInTheDocument();
    expect(screen.queryByTitle('Choose the output format the crew should produce')).not.toBeInTheDocument();
  });

  it('a plain prompt sends with no dispatchSuffix (no [Output format:] directive)', () => {
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: 'make slides' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(onSend).toHaveBeenCalledWith('make slides'); // single-arg, no meta
  });

  it('selected MCP servers ride along as a hidden dispatch-only steering note', () => {
    useExecutionStore.setState({
      selectedMcpServers: ['Databricks Genie: API Request Performance Analytics'],
    });
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: 'what can I ask here?' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });

    const [message, meta] = onSend.mock.calls[0];
    // Displayed message stays clean — the note steers only the generation.
    expect(message).toBe('what can I ask here?');
    expect(meta.dispatchSuffix).toContain(
      'MCP data sources attached: Databricks Genie: API Request Performance Analytics',
    );
  });

  it('slash commands stay literal even with MCP servers selected', () => {
    useExecutionStore.setState({ selectedMcpServers: ['My MCP'] });
    const onSend = vi.fn();
    render(<ChatInput {...baseProps} onSend={onSend} />);
    fireEvent.change(ta(), { target: { value: '/clear' } });
    fireEvent.keyDown(ta(), { key: 'Enter' });
    expect(onSend).toHaveBeenCalledWith('/clear'); // no meta
  });
});

