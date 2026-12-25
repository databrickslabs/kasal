/**
 * Shared helpers for the useDispatcher test files.
 *
 * Each test file mocks '../api/dispatcher' and '../utils/markdown' and imports
 * this module AFTER those mocks, so `dispatch` / `generateId` below are the
 * mocked functions. `resetDispatcherTestState` is the per-test reset.
 */
import { vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { useDispatcher } from './useDispatcher';
import { useChatEffortStore } from '../../../store/chatEffort';
import { dispatch } from '../api/dispatcher';
import { generateId } from '../utils/markdown';
import type { DispatchResult, GenerationCompleteData } from '../types/dispatcher';

export const mockedDispatch = vi.mocked(dispatch);
const mockedGenerateId = vi.mocked(generateId);

export const ASSISTANT_ID = 'assistant-id-1';

export function makeOptions(overrides: Record<string, unknown> = {}) {
  return {
    saveUserMessage: vi.fn(async () => 'user-msg-id'),
    addMessage: vi.fn((_role: string, _content: string) => 'user-msg-id'),
    addMessageToTargetSession: vi.fn(() => 'targeted-msg-id'),
    updateMessage: vi.fn(),
    updateMessageInTargetSession: vi.fn(),
    onStartGenerationStream: vi.fn(),
    onStartExecutionStream: vi.fn(),
    onExecuteCrew: vi.fn(),
    onExecuteFlow: vi.fn(),
    onExecuteGenerated: vi.fn(),
    getCurrentSessionId: vi.fn(() => 'session-1'),
    ensureSession: vi.fn(async () => 'session-1'),
    ...overrides,
  };
}

export function result(
  intent: DispatchResult['dispatcher']['intent'],
  generation_result: unknown,
): DispatchResult {
  return {
    dispatcher: { intent, confidence: 1, extracted_info: {} },
    generation_result,
    service_called: null,
  };
}

// ChatMode run settings the hook passes to dispatch() as the 4th arg. Defaults:
// session-1 (getCurrentSessionId), and the execution store's own defaults
// (workspace-wide memory recall, memory OFF by default since the "default to
// Session memory" change — disable_memory: true, no MCP servers). The 5th arg
// is the CLEAN user message (before the intent-steering prefix is added).
export const RUN_SETTINGS = {
  execution_effort: { tier: 'medium' },
  auto_execute: true,
  session_id: 'session-1',
  user_message_id: 'user-msg-id',
  memory_workspace_scope: true,
  disable_memory: true,
  mcp_servers: [],
  agentbricks_endpoints: [],
  // No skills picked by default (empty selection in the store).
  skills: [],
  // Default answer mode is 'chat' (single light agent) — also skips the
  // crew-plan steering prefix (research/deep keep it).
  chat_mode_type: 'chat',
  // Default SOURCE is "build new". A separate axis from the answer mode, so it
  // travels as its own field rather than a fourth chat_mode_type.
  prefer_existing: false,
};

/** The per-test reset every useDispatcher test file runs in its `beforeEach`. */
export function resetDispatcherTestState() {
  vi.clearAllMocks();
  useChatEffortStore.setState({ settings: { tier: 'medium' } });
  mockedGenerateId.mockReturnValue(ASSISTANT_ID);
  // Reset the shared store's answer mode so each test starts at the 'chat'
  // default (tests that need crew augmentation opt into research explicitly).
  // Silence console noise from the hook.
  vi.spyOn(console, 'info').mockImplementation(() => undefined);
}

/** Sends one message whose dispatch resolves to `intent`; returns the options. */
export async function runIntent(
  intent: DispatchResult['dispatcher']['intent'],
  genResult: unknown,
  optsOverride: Record<string, unknown> = {},
) {
  const opts = makeOptions(optsOverride);
  mockedDispatch.mockResolvedValue(result(intent, genResult));
  const { result: hook } = renderHook(() => useDispatcher(opts));
  await act(async () => {
    await hook.current.sendMessage('hi crew', 'm');
  });
  return opts;
}

/** Runs a generate_crew dispatch and returns the generation data it posted. */
export async function runGen(genResult: unknown) {
  const opts = makeOptions();
  mockedDispatch.mockResolvedValue(result('generate_crew', genResult));
  const { result: hook } = renderHook(() => useDispatcher(opts));
  await act(async () => {
    await hook.current.sendMessage('hi crew');
  });
  const update = opts.updateMessageInTargetSession.mock.calls[0][2];
  return update.resultData as GenerationCompleteData;
}
