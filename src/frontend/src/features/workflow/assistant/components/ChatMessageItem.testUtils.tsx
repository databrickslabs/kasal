/**
 * Shared mocks, fixtures and helpers for the ChatMessageItem test files.
 *
 * Each test file registers the module mocks with
 * `vi.mock(path, async () => (await import('./ChatMessageItem.testUtils')).xxxModule())`.
 * This module must not import ChatMessageItem itself: the factories load it
 * while ChatMessageItem's imports resolve.
 */
import React from 'react';
import { vi } from 'vitest';
import type { ChatMessage } from '../types/index';

// ---------------------------------------------------------------------------
// Module factories
// ---------------------------------------------------------------------------

// Mock MessageRenderer -- we only need to verify what content is passed in
export const messageRendererModule = () => ({
  MessageContent: ({ content }: { content: string }) => (
    <div data-testid="message-content">{content}</div>
  ),
});

export const richMessageContentModule = () => ({
  default: ({ content, streaming }: { content: string; streaming?: boolean }) => (
    <div data-testid="rich-message-content" data-streaming={streaming}>{content}</div>
  ),
});

// Mock textProcessing utilities so we can control markdown detection
export const mockStripAnsiEscapes = vi.fn((text: string) => text);
export const mockIsMarkdown = vi.fn((_text: string) => false);
export const mockIsHtmlDocument = vi.fn((_text: string) => false);

export const textProcessingModule = () => ({
  stripAnsiEscapes: (text: string) => mockStripAnsiEscapes(text),
  isMarkdown: (text: string) => mockIsMarkdown(text),
  isHtmlDocument: (text: string) => mockIsHtmlDocument(text),
});

// MUI Fade can interfere with rendering in tests -- simplify it
export const fadeModule = () => ({
  default: ({ children }: { children: React.ReactElement }) => children,
});

// Mock GenieSpaceConfigPrompt for genie config metadata tests
export const genieSpaceConfigPromptModule = () => ({
  GenieSpaceConfigPrompt: ({ configs }: { configs: unknown[] }) => (
    <div data-testid="genie-config-prompt">{configs.length} configs</div>
  ),
});

// Mock the A2UI surface card so these tests don't pull in the full renderer
// (the real parseUiDocument still decides whether it is used).
export const uiSurfaceResultModule = () => ({
  UiSurfaceResult: () => <div data-testid="ui-surface-result" />,
  UiSurfaceView: () => <div data-testid="ui-surface-view" />,
});

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

export function makeMessage(overrides: Partial<ChatMessage> = {}): ChatMessage {
  return {
    id: 'msg-1',
    type: 'assistant',
    content: 'Hello world',
    timestamp: new Date('2025-06-15T12:00:00Z'),
    ...overrides,
  };
}

/** Clears the mocks and restores the pass-through text processing defaults. */
export const resetMocks = () => {
  vi.clearAllMocks();
  mockStripAnsiEscapes.mockImplementation((t: string) => t);
  mockIsMarkdown.mockReturnValue(false);
  mockIsHtmlDocument.mockReturnValue(false);
};
