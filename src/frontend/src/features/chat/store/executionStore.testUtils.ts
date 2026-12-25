/**
 * Shared helpers for the executionStore test files.
 *
 * Each test file declares the same four module mocks (sessionStore,
 * sessionApi, preview, sessionPreview) and imports this module AFTER them, so
 * the imports below resolve to those mocks. `resetExecutionStoreTestState` is
 * the per-test reset every file runs in its `beforeEach`.
 */
import { vi, type Mock } from 'vitest';
import { useExecutionStore } from './executionStore';
import { useSessionStore } from '../../../app/sessions/sessionStore';
import { saveSessionPreview, getSessionPreview, clearSessionRunningJob } from '../persistence/sessionApi';
import { parsePreviewContent } from '../utils/preview';
import type { PreviewContent } from '../types/preview';
import { deriveSessionPreviews } from '../utils/sessionPreview';

/** The mocked sessionStore state the store under test writes chat messages to. */
type MockedSessionState = {
  currentSessionId: string | null;
  addMessage: Mock;
  addMessageToTargetSession: Mock;
  updateMessageInTargetSession: Mock;
  updateMessage: Mock;
  messages: Record<string, unknown>[];
};

// Typed helpers to access the mocked sessionStore state
export const sessionState = () =>
  (useSessionStore as unknown as { getState: () => MockedSessionState }).getState();
export const setCurrentSessionId = (id: string | null) => {
  sessionState().currentSessionId = id;
};

export const mockedSave = saveSessionPreview as unknown as Mock;
export const mockedGet = getSessionPreview as unknown as Mock;
export const mockedClearMarker = clearSessionRunningJob as unknown as Mock;
export const mockedParse = parsePreviewContent as unknown as Mock;
export const mockedDerive = deriveSessionPreviews as unknown as Mock;

// Capture the pristine initial state so each test resets cleanly
export const initialState = useExecutionStore.getState();

export const preview: PreviewContent = { type: 'ui', data: '<p>hi</p>', title: 'T' };

const resetStore = () => {
  useExecutionStore.setState({
    activeExecution: null,
    isExecuting: false,
    isGenerating: false,
    isLoading: false,
    executionContext: null,
    previewContent: null,
    previewOwnerSessionId: null,
    previewHistory: [],
    previewIndex: 0,
    chatCollapsed: false,
    executionOwnerSessionId: null,
  });
};

/** The per-test reset: clear mock calls, no current session, a fresh live slot. */
export function resetExecutionStoreTestState() {
  vi.clearAllMocks();
  setCurrentSessionId(null);
  mockedGet.mockResolvedValue(undefined);
  mockedParse.mockReset();
  resetStore();
}
