/**
 * Unit tests for ChatMessageItem: execution and trace metadata, assistant
 * results, Genie config metadata, raw HTML documents and A2UI results; shared mocks and helpers in
 * ChatMessageItem.testUtils.tsx.
 */
import { vi, beforeEach, describe, it, expect } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import { ChatMessageItem } from './ChatMessageItem';
import { makeMessage, mockIsHtmlDocument, resetMocks } from './ChatMessageItem.testUtils';

vi.mock('./MessageRenderer', async () => (await import('./ChatMessageItem.testUtils')).messageRendererModule());
vi.mock('../../../chat/components/Chat/MessageContent', async () => (await import('./ChatMessageItem.testUtils')).richMessageContentModule());
vi.mock('../utils/textProcessing', async () => (await import('./ChatMessageItem.testUtils')).textProcessingModule());
vi.mock('@mui/material/Fade', async () => (await import('./ChatMessageItem.testUtils')).fadeModule());
vi.mock('../GenieSpaceConfigPrompt', async () => (await import('./ChatMessageItem.testUtils')).genieSpaceConfigPromptModule());
vi.mock('./UiSurfaceResult', async () => (await import('./ChatMessageItem.testUtils')).uiSurfaceResultModule());

describe('ChatMessageItem', () => {
  beforeEach(resetMocks);

  // =========================================================================
  // 8. Execution / trace metadata chips
  // =========================================================================

  describe('execution and trace metadata', () => {
    it('displays eventSource chip for execution messages', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Running task',
            eventSource: 'crew_engine',
          })}
        />
      );

      expect(screen.getByText('crew_engine')).toBeInTheDocument();
    });

    it('displays eventContext chip for trace messages', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'trace',
            content: 'Trace data',
            eventContext: 'agent_step',
          })}
        />
      );

      expect(screen.getByText('agent_step')).toBeInTheDocument();
    });

    it('displays both eventSource and eventContext when both are present', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Data',
            eventSource: 'source_val',
            eventContext: 'context_val',
          })}
        />
      );

      expect(screen.getByText('source_val')).toBeInTheDocument();
      expect(screen.getByText('context_val')).toBeInTheDocument();
    });

    it('shows open logs button when jobId and onOpenLogs are provided', () => {
      const onOpenLogs = vi.fn();

      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Running',
            jobId: 'job-123',
          })}
          onOpenLogs={onOpenLogs}
        />
      );

      const logButton = screen.getByRole('button');
      expect(logButton).toBeInTheDocument();
    });

    it('calls onOpenLogs with jobId when the logs button is clicked', () => {
      const onOpenLogs = vi.fn();

      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Running',
            jobId: 'job-456',
          })}
          onOpenLogs={onOpenLogs}
        />
      );

      const logButton = screen.getByRole('button');
      fireEvent.click(logButton);
      expect(onOpenLogs).toHaveBeenCalledWith('job-456');
    });

    it('does not show open logs button when jobId is absent', () => {
      const onOpenLogs = vi.fn();

      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Running',
          })}
          onOpenLogs={onOpenLogs}
        />
      );

      expect(screen.queryByRole('button')).not.toBeInTheDocument();
    });

    it('does not show open logs button when onOpenLogs is not provided', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'execution',
            content: 'Running',
            jobId: 'job-789',
          })}
        />
      );

      expect(screen.queryByRole('button')).not.toBeInTheDocument();
    });
  });

  // =========================================================================
  // 9. Assistant messages with result objects (agent/task/crew generation)
  // =========================================================================

  describe('assistant result rendering', () => {
    it('renders generated agent details when intent is generate_agent', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            content: 'Agent created',
            result: {
              agent: { name: 'Research Bot', role: 'Senior Researcher' },
            },
          })}
        />
      );

      expect(screen.getByText('Research Bot')).toBeInTheDocument();
      expect(screen.getByText('Role: Senior Researcher')).toBeInTheDocument();
      expect(screen.getByText(/created an agent/i)).toBeInTheDocument();
    });

    it('renders generated task details when intent is generate_task', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_task',
            content: 'Task created',
            result: {
              task: { name: 'Data Analysis', description: 'Analyze the dataset' },
            },
          })}
        />
      );

      expect(screen.getByText('Data Analysis')).toBeInTheDocument();
      expect(screen.getByText('Analyze the dataset')).toBeInTheDocument();
      expect(screen.getByText(/created a task/i)).toBeInTheDocument();
    });

    it('renders generated crew with agents and tasks', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_crew',
            content: 'Crew created',
            result: {
              crew: {
                agents: [{ name: 'Agent A' }, { name: 'Agent B' }],
                tasks: [{ name: 'Task X' }, { name: 'Task Y' }],
              },
            },
          })}
        />
      );

      expect(screen.getByText(/created a complete plan/i)).toBeInTheDocument();
      expect(screen.getByText('Agents:')).toBeInTheDocument();
      expect(screen.getByText('Tasks:')).toBeInTheDocument();
    });

    it('renders crew with only agents (no tasks)', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_crew',
            content: 'Crew with agents only',
            result: {
              crew: {
                agents: [{ name: 'Solo Agent' }],
                tasks: [],
              },
            },
          })}
        />
      );

      expect(screen.getByText('Agents:')).toBeInTheDocument();
      expect(screen.queryByText('Tasks:')).not.toBeInTheDocument();
    });

    it('renders crew with only tasks (no agents)', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_crew',
            content: 'Crew with tasks only',
            result: {
              crew: {
                agents: [],
                tasks: [{ name: 'Solo Task' }],
              },
            },
          })}
        />
      );

      expect(screen.queryByText('Agents:')).not.toBeInTheDocument();
      expect(screen.getByText('Tasks:')).toBeInTheDocument();
    });

    it('falls back to default MessageContent when assistant has result but unknown intent', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'unknown_action',
            content: 'Fallback content',
            result: { something: 'else' },
          })}
        />
      );

      expect(screen.getByTestId('message-content')).toHaveTextContent('Fallback content');
    });

    it('falls back to default MessageContent when assistant has result but no matching key', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            content: 'No agent key',
            result: { notAgent: true },
          })}
        />
      );

      expect(screen.getByTestId('message-content')).toHaveTextContent('No agent key');
    });
  });

  // =========================================================================
  // 10. Genie config metadata rendering
  // =========================================================================

  describe('genie config metadata rendering', () => {
    it('renders genie config prompt when metadata type is genie_config_needed', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            content: 'Configure Genie spaces',
            metadata: {
              type: 'genie_config_needed',
              configs: [
                { toolName: 'GenieTool', taskNodeId: 'task-1', taskName: 'Test Task' },
              ],
            },
          })}
        />
      );

      expect(screen.getByTestId('genie-config-prompt')).toBeInTheDocument();
      expect(screen.getByText('1 configs')).toBeInTheDocument();
    });

    it('renders normal message content when no metadata is present', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            content: 'Normal response',
          })}
        />
      );

      expect(screen.queryByTestId('genie-config-prompt')).not.toBeInTheDocument();
      expect(screen.getByTestId('message-content')).toHaveTextContent('Normal response');
    });
  });

  // =========================================================================
  // 12. Raw HTML document wrapping
  // =========================================================================

  describe('raw HTML document wrapping', () => {
    it('sends raw HTML documents to the shared live renderer', () => {
      mockIsHtmlDocument.mockReturnValue(true);

      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            content: '<!doctype html><html><body>Hello</body></html>',
          })}
        />
      );

      const messageContent = screen.getByTestId('rich-message-content');
      expect(messageContent.textContent).toContain('```html');
      expect(messageContent.textContent).toContain('<!doctype html>');
    });
    it('renders HTML from the final result envelope and streams incomplete fences', () => {
      const content = '```html\n<div>Report</div>\n```';
      const view = render(<ChatMessageItem message={makeMessage({ type: 'result', content: JSON.stringify({ value: content }) })} />);
      expect(screen.getByTestId('rich-message-content')).toHaveTextContent('Report');
      expect(screen.queryByTestId('message-content')).toBeNull();
      view.rerender(<ChatMessageItem message={makeMessage({ content: '```html\n<div>Building', isIntermediate: true })} />);
      expect(screen.getByTestId('rich-message-content')).toHaveAttribute('data-streaming', 'true');
    });

    it('does not wrap non-HTML content in a code fence', () => {
      mockIsHtmlDocument.mockReturnValue(false);

      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            content: 'Just a regular message',
          })}
        />
      );

      const messageContent = screen.getByTestId('message-content');
      expect(messageContent.textContent).not.toContain('```');
      expect(messageContent.textContent).toBe('Just a regular message');
    });
  });

  // =========================================================================
  // A2UI result rendering
  // =========================================================================

  describe('A2UI result rendering', () => {
    const a2uiDoc = JSON.stringify({
      messages: [
        { createSurface: { surfaceId: 's1', catalogId: 'basic' } },
        {
          updateComponents: {
            surfaceId: 's1',
            components: [
              { id: 'root', component: 'Column', children: ['t'] },
              { id: 't', component: 'Text', variant: 'h1', text: 'Hello Report' },
            ],
          },
        },
      ],
    });

    // The runner's terminal result: markdown answer + composed surface in one
    // envelope. The answer must render FIRST, the Generated UI card second.
    const a2uiEnvelope = JSON.stringify({
      text: '# Final Answer\n\nEverything went well.',
      a2ui: {
        surfaceKind: 'presentation',
        root: 'deck',
        components: [
          { id: 'deck', component: 'SlideDeck', children: ['s1'] },
          { id: 's1', component: 'Slide', variant: 'title', title: 'Slide One' },
        ],
        dataModel: {},
      },
    });

    it('renders an A2UI result message as the designed surface, not raw JSON', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: a2uiDoc })} />
      );

      expect(screen.getByTestId('ui-surface-result')).toBeInTheDocument();
      // The raw JSON dump must NOT also render.
      expect(screen.queryByText(/createSurface/)).not.toBeInTheDocument();
      // A legacy doc carries no answer text — nothing extra renders above the card.
      expect(screen.queryByTestId('result-text')).not.toBeInTheDocument();
    });

    it('renders the answer text BEFORE the Generated UI card for {text, a2ui} envelopes', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: a2uiEnvelope })} />
      );

      const textBox = screen.getByTestId('result-text');
      const card = screen.getByTestId('ui-surface-result');
      expect(textBox.textContent).toContain('Final Answer');
      // DOM order: the answer text precedes the Generated UI card.
      expect(
        textBox.compareDocumentPosition(card) & Node.DOCUMENT_POSITION_FOLLOWING
      ).toBeTruthy();
    });

    it('shows the canonical A2UI surface without a second HTML version of it', () => {
      const envelope = JSON.parse(a2uiEnvelope);
      envelope.text = '<!-- Start Screen -->\n<div>Quiz questions</div>';
      render(<ChatMessageItem message={makeMessage({ type: 'result', content: JSON.stringify(envelope) })} />);
      expect(screen.getByTestId('ui-surface-result')).toBeInTheDocument();
      expect(screen.queryByTestId('rich-message-content')).toBeNull();
      expect(screen.queryByTestId('result-text')).toBeNull();
    });

    it('renders the envelope answer text plain (no bordered container)', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: a2uiEnvelope })} />
      );

      const style = window.getComputedStyle(screen.getByTestId('result-text'));
      expect(style.borderStyle === '' || style.borderStyle === 'none').toBe(true);
      expect(['', 'transparent', 'rgba(0, 0, 0, 0)']).toContain(style.backgroundColor);
    });

    it('keeps the raw JSON rendering for non-A2UI result messages', () => {
      render(
        <ChatMessageItem
          message={makeMessage({ type: 'result', content: '{"status": "ok", "count": 42}' })}
        />
      );

      expect(screen.queryByTestId('ui-surface-result')).not.toBeInTheDocument();
    });
  });
});
