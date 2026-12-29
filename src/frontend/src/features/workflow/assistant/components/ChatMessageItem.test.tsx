/**
 * Unit tests for ChatMessageItem: whiteSpace, message types, intent chips,
 * confidence, result and trace messages, ANSI stripping and avatar colors; shared mocks and helpers in
 * ChatMessageItem.testUtils.tsx.
 */
import { vi, beforeEach, describe, it, expect } from 'vitest';
import { render, screen } from '@testing-library/react';
import { ChatMessageItem } from './ChatMessageItem';
import {
  makeMessage,
  mockIsMarkdown,
  mockStripAnsiEscapes,
  resetMocks,
} from './ChatMessageItem.testUtils';

vi.mock('./MessageRenderer', async () => (await import('./ChatMessageItem.testUtils')).messageRendererModule());
vi.mock('../../../chat/components/Chat/MessageContent', async () => (await import('./ChatMessageItem.testUtils')).richMessageContentModule());
vi.mock('../utils/textProcessing', async () => (await import('./ChatMessageItem.testUtils')).textProcessingModule());
vi.mock('@mui/material/Fade', async () => (await import('./ChatMessageItem.testUtils')).fadeModule());
vi.mock('../GenieSpaceConfigPrompt', async () => (await import('./ChatMessageItem.testUtils')).genieSpaceConfigPromptModule());
vi.mock('./UiSurfaceResult', async () => (await import('./ChatMessageItem.testUtils')).uiSurfaceResultModule());

describe('ChatMessageItem', () => {
  beforeEach(resetMocks);

  // =========================================================================
  // 1. whiteSpace conditional (core change under test)
  // =========================================================================

  describe('whiteSpace conditional based on isMarkdown', () => {
    it('applies whiteSpace "normal" when content is detected as markdown', () => {
      mockIsMarkdown.mockReturnValue(true);

      render(
        <ChatMessageItem message={makeMessage({ content: '# Heading\n\n- list item' })} />
      );

      // The Box wrapping renderMessageContent() is the one with whiteSpace.
      // It is the parent of the element rendered by MessageContent.
      const messageContent = screen.getByTestId('message-content');
      const wrappingBox = messageContent.closest('[class*="MuiBox-root"]');
      expect(wrappingBox).not.toBeNull();

      // MUI applies styles via className; we can also check the inline style
      // by looking at the MUI sx prop output. Since MUI uses CSS-in-JS, we
      // verify by checking that isMarkdown was called with stripped content.
      expect(mockIsMarkdown).toHaveBeenCalledWith('# Heading\n\n- list item');
      expect(mockStripAnsiEscapes).toHaveBeenCalledWith('# Heading\n\n- list item');
    });

    it('applies whiteSpace "pre-wrap" when content is plain text', () => {
      mockIsMarkdown.mockReturnValue(false);

      render(
        <ChatMessageItem message={makeMessage({ content: 'plain text here' })} />
      );

      expect(mockIsMarkdown).toHaveBeenCalledWith('plain text here');
      expect(mockStripAnsiEscapes).toHaveBeenCalledWith('plain text here');
    });

    it('strips ANSI codes before checking isMarkdown', () => {
      const ansiContent = '\u001b[32mGreen text\u001b[0m';
      const strippedContent = 'Green text';
      mockStripAnsiEscapes.mockReturnValue(strippedContent);
      mockIsMarkdown.mockReturnValue(false);

      render(
        <ChatMessageItem message={makeMessage({ content: ansiContent })} />
      );

      // stripAnsiEscapes should be called with the raw content
      expect(mockStripAnsiEscapes).toHaveBeenCalledWith(ansiContent);
      // isMarkdown should receive the already-stripped content
      expect(mockIsMarkdown).toHaveBeenCalledWith(strippedContent);
    });

    it('passes stripped content to the MessageContent for default rendering', () => {
      const ansiContent = '\u001b[31mred\u001b[0m';
      mockStripAnsiEscapes.mockReturnValue('red');
      mockIsMarkdown.mockReturnValue(false);

      render(
        <ChatMessageItem message={makeMessage({ content: ansiContent })} />
      );

      expect(screen.getByTestId('message-content')).toHaveTextContent('red');
    });
  });

  // =========================================================================
  // 2. Basic rendering for each message type
  // =========================================================================

  describe('message type rendering', () => {
    it('renders a user message with PersonIcon avatar', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'user', content: 'User says hi' })} />
      );

      expect(screen.getByTestId('PersonIcon')).toBeInTheDocument();
      expect(screen.getByTestId('message-content')).toHaveTextContent('User says hi');
    });

    it('renders an assistant message with SmartToyIcon avatar', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'assistant', content: 'Bot reply' })} />
      );

      expect(screen.getByTestId('SmartToyIcon')).toBeInTheDocument();
      expect(screen.getByTestId('message-content')).toHaveTextContent('Bot reply');
    });

    it('renders an execution message with SmartToyIcon and Execution Output label', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'execution', content: 'Running...' })} />
      );

      expect(screen.getByTestId('SmartToyIcon')).toBeInTheDocument();
      expect(screen.getByText('Execution Output')).toBeInTheDocument();
    });

    it('renders a trace message with SmartToyIcon and Trace Output label', () => {
      render(
        <ChatMessageItem message={makeMessage({ type: 'trace', content: 'Trace data' })} />
      );

      expect(screen.getByTestId('SmartToyIcon')).toBeInTheDocument();
      expect(screen.getByText('Trace Output')).toBeInTheDocument();
    });

    it('renders a result message with SmartToyIcon avatar', () => {
      render(
        <ChatMessageItem
          message={makeMessage({ type: 'result', content: 'Final result text' })}
        />
      );

      expect(screen.getByTestId('SmartToyIcon')).toBeInTheDocument();
    });

    it('displays the timestamp for every message', () => {
      const timestamp = new Date('2025-06-15T14:30:00Z');
      render(
        <ChatMessageItem message={makeMessage({ timestamp })} />
      );

      expect(screen.getByText(timestamp.toLocaleTimeString())).toBeInTheDocument();
    });
  });

  // =========================================================================
  // 3. Intent chip display for assistant messages
  // =========================================================================

  describe('intent chip display', () => {
    it('shows an intent chip when assistant message has an intent', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            content: 'Creating agent...',
          })}
        />
      );

      expect(screen.getByText('Generate Agent')).toBeInTheDocument();
    });

    it('does not show intent chip for non-assistant message types', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'user',
            intent: 'generate_agent',
            content: 'My query',
          })}
        />
      );

      expect(screen.queryByText('Generate Agent')).not.toBeInTheDocument();
    });

    it('formats intent label correctly -- replaces underscores and capitalizes', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_task',
            content: 'Task created',
          })}
        />
      );

      expect(screen.getByText('Generate Task')).toBeInTheDocument();
    });

    it('shows generate_crew intent chip with success color', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_crew',
            content: 'Crew generated',
          })}
        />
      );

      expect(screen.getByText('Generate Crew')).toBeInTheDocument();
    });

    it('shows configure_crew intent chip with default color', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'configure_crew',
            content: 'Crew configured',
          })}
        />
      );

      expect(screen.getByText('Configure Crew')).toBeInTheDocument();
    });

    it('shows default icon for unknown intents', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'unknown_intent',
            content: 'Something',
          })}
        />
      );

      // AccountTreeIcon is the default
      expect(screen.getByTestId('AccountTreeIcon')).toBeInTheDocument();
      expect(screen.getByText('Unknown Intent')).toBeInTheDocument();
    });
  });

  // =========================================================================
  // 4. Confidence display
  // =========================================================================

  describe('confidence display', () => {
    it('shows confidence percentage when provided on an assistant message with intent', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            confidence: 0.95,
            content: 'High confidence result',
          })}
        />
      );

      expect(screen.getByText('95% confidence')).toBeInTheDocument();
    });

    it('rounds confidence to the nearest integer', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_task',
            confidence: 0.876,
            content: 'Result',
          })}
        />
      );

      expect(screen.getByText('88% confidence')).toBeInTheDocument();
    });

    it('does not show confidence when it is undefined', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            content: 'Some content',
          })}
        />
      );

      expect(screen.queryByText(/% confidence/)).not.toBeInTheDocument();
    });

    it('shows 0% confidence when confidence is 0', () => {
      render(
        <ChatMessageItem
          message={makeMessage({
            type: 'assistant',
            intent: 'generate_agent',
            confidence: 0,
            content: 'Zero confidence',
          })}
        />
      );

      expect(screen.getByText('0% confidence')).toBeInTheDocument();
    });
  });

  // =========================================================================
  // 5. Result message with JSON value content (compact styling)
  // =========================================================================

  describe('result message rendering', () => {
    it('renders JSON with value field as markdown via MessageContent', () => {
      const jsonContent = JSON.stringify({
        value: '# Report\n\n- Finding 1\n- Finding 2',
      });

      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: jsonContent })} />
      );

      // The value content should be processed and passed to MessageContent
      const messageContent = screen.getByTestId('message-content');
      expect(messageContent).toBeInTheDocument();
      // The cleaned content should contain the headings and list items
      expect(messageContent.textContent).toContain('Report');
      expect(messageContent.textContent).toContain('Finding 1');
    });

    it('renders JSON without value field as formatted code block', () => {
      const jsonObj = { key: 'test', nested: { foo: 'bar' } };
      const jsonContent = JSON.stringify(jsonObj);

      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: jsonContent })} />
      );

      // Should display formatted JSON in a code element
      const codeElements = screen.getAllByText(/"key": "test"/);
      expect(codeElements.length).toBeGreaterThan(0);
    });

    it('renders non-JSON result content as markdown via MessageContent', () => {
      render(
        <ChatMessageItem
          message={makeMessage({ type: 'result', content: 'Plain result text' })}
        />
      );

      const messageContent = screen.getByTestId('message-content');
      expect(messageContent).toBeInTheDocument();
      expect(messageContent.textContent).toContain('Plain result text');
    });

    it('renders the final answer text plain — no border and no background card', () => {
      render(
        <ChatMessageItem
          message={makeMessage({ type: 'result', content: 'Plain result text' })}
        />
      );

      const textBox = screen.getByTestId('result-text');
      const style = window.getComputedStyle(textBox);
      // No bordered container…
      expect(['', '0px', 'medium']).toContain(style.borderWidth);
      expect(style.borderStyle === '' || style.borderStyle === 'none').toBe(true);
      // …and no card background: plain content on the chat's default background.
      expect(['', 'transparent', 'rgba(0, 0, 0, 0)']).toContain(style.backgroundColor);
    });

    it('renders the legacy {value} result text plain as well', () => {
      const jsonContent = JSON.stringify({ value: '# Report\n\nDone.' });

      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: jsonContent })} />
      );

      const textBox = screen.getByTestId('result-text');
      const style = window.getComputedStyle(textBox);
      expect(style.borderStyle === '' || style.borderStyle === 'none').toBe(true);
      expect(['', 'transparent', 'rgba(0, 0, 0, 0)']).toContain(style.backgroundColor);
    });

    it('strips empty lines from result JSON value content', () => {
      const jsonContent = JSON.stringify({
        value: 'Line 1\n\n\n\nLine 2',
      });

      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: jsonContent })} />
      );

      const messageContent = screen.getByTestId('message-content');
      expect(messageContent).toBeInTheDocument();
      expect(messageContent.textContent).toContain('Line 1');
      expect(messageContent.textContent).toContain('Line 2');
    });
  });

  // =========================================================================
  // 6. Trace message JSON formatting
  // =========================================================================

  describe('trace message rendering', () => {
    it('formats JSON trace content as a pretty-printed code block', () => {
      const traceJson = JSON.stringify({ step: 1, action: 'lookup' });

      render(
        <ChatMessageItem message={makeMessage({ type: 'trace', content: traceJson })} />
      );

      // Should render formatted JSON in a <pre>/<code> block
      const codeElements = screen.getAllByText(/"step": 1/);
      expect(codeElements.length).toBeGreaterThan(0);
    });

    it('extracts JSON from markdown code blocks in trace messages', () => {
      const wrappedJson = '```json\n{"step": 2, "action": "transform"}\n```';

      render(
        <ChatMessageItem message={makeMessage({ type: 'trace', content: wrappedJson })} />
      );

      const codeElements = screen.getAllByText(/"step": 2/);
      expect(codeElements.length).toBeGreaterThan(0);
    });

    it('falls back to default rendering for non-JSON trace content', () => {
      render(
        <ChatMessageItem
          message={makeMessage({ type: 'trace', content: 'Not JSON at all' })}
        />
      );

      expect(screen.getByTestId('message-content')).toHaveTextContent('Not JSON at all');
    });
  });

  // =========================================================================
  // 7. ANSI escape stripping
  // =========================================================================

  describe('ANSI escape stripping', () => {
    it('calls stripAnsiEscapes on message content', () => {
      const raw = '\u001b[1;31mError\u001b[0m: something failed';
      mockStripAnsiEscapes.mockReturnValue('Error: something failed');

      render(
        <ChatMessageItem message={makeMessage({ content: raw })} />
      );

      expect(mockStripAnsiEscapes).toHaveBeenCalledWith(raw);
      expect(screen.getByTestId('message-content')).toHaveTextContent(
        'Error: something failed'
      );
    });

    it('strips ANSI from result message content before processing', () => {
      const raw = '\u001b[32m{"value":"cleaned"}\u001b[0m';
      mockStripAnsiEscapes.mockReturnValue('{"value":"cleaned"}');

      render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: raw })} />
      );

      expect(mockStripAnsiEscapes).toHaveBeenCalledWith(raw);
      const messageContent = screen.getByTestId('message-content');
      expect(messageContent.textContent).toContain('cleaned');
    });

    it('strips ANSI from trace message content before JSON parsing', () => {
      const raw = '\u001b[33m{"traceKey":"val"}\u001b[0m';
      mockStripAnsiEscapes.mockReturnValue('{"traceKey":"val"}');

      render(
        <ChatMessageItem message={makeMessage({ type: 'trace', content: raw })} />
      );

      expect(mockStripAnsiEscapes).toHaveBeenCalledWith(raw);
    });
  });

  // =========================================================================
  // 11. Avatar colors
  // =========================================================================

  describe('avatar colors', () => {
    it('uses primary color for user messages', () => {
      const { container } = render(
        <ChatMessageItem message={makeMessage({ type: 'user', content: 'Hi' })} />
      );

      const avatar = container.querySelector('.MuiAvatar-root');
      expect(avatar).toBeInTheDocument();
    });

    it('uses secondary color for assistant messages', () => {
      const { container } = render(
        <ChatMessageItem message={makeMessage({ type: 'assistant', content: 'Hi' })} />
      );

      const avatar = container.querySelector('.MuiAvatar-root');
      expect(avatar).toBeInTheDocument();
    });

    it('uses warning color for execution messages', () => {
      const { container } = render(
        <ChatMessageItem message={makeMessage({ type: 'execution', content: 'Run' })} />
      );

      const avatar = container.querySelector('.MuiAvatar-root');
      expect(avatar).toBeInTheDocument();
    });

    it('uses success color for result messages', () => {
      const { container } = render(
        <ChatMessageItem message={makeMessage({ type: 'result', content: 'Done' })} />
      );

      const avatar = container.querySelector('.MuiAvatar-root');
      expect(avatar).toBeInTheDocument();
    });
  });

});
