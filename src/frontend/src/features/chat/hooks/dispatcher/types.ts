/**
 * Contracts of the ChatMode dispatcher hook (`../useDispatcher`): what its host
 * passes in, what one send carries, and the guard lease a send holds.
 */
import type { ChatMessage, ImageRef } from '../../types/chat';
import type {
  CatalogLoadResult,
  FlowLoadResult,
  GenerationCompleteData,
  RoutedRunFields,
} from '../../types/dispatcher';

export type PlanData = NonNullable<CatalogLoadResult['plan']>;
export type FlowData = NonNullable<FlowLoadResult['flow']>;

export interface UseDispatcherOptions {
  saveUserMessage: (sessionId: string, content: string, extra?: Partial<ChatMessage>) => Promise<string>;
  addMessage: (
    role: ChatMessage['role'],
    content: string,
    extra?: Partial<ChatMessage>
  ) => string;
  addMessageToTargetSession: (
    targetSessionId: string,
    role: ChatMessage['role'],
    content: string,
    extra?: Partial<ChatMessage>
  ) => string;
  updateMessage: (id: string, updates: Partial<ChatMessage>) => void;
  updateMessageInTargetSession: (
    targetSessionId: string,
    id: string,
    updates: Partial<ChatMessage>,
  ) => void;
  onStartGenerationStream: (generationId: string, sessionId: string) => void;
  onStartExecutionStream: (jobId: string, sessionId?: string) => void;
  onExecuteCrew?: (plan: PlanData, routed?: RoutedRunFields) => void;
  onExecuteFlow?: (flow: FlowData, routed?: RoutedRunFields) => void;
  onExecuteGenerated?: (data: GenerationCompleteData, spaceId?: string) => void;
  /** Fired when a crew/flow is LOADED (not run) so the host can make the chat
   *  submit button run it. sessionId is the session the plan was loaded into. */
  onCrewLoaded?: (plan: PlanData, sessionId: string | null) => void;
  onFlowLoaded?: (flow: FlowData, sessionId: string | null) => void;
  getCurrentSessionId: () => string | null;
  /** Resolve the current session id, lazily creating one if none exists yet.
   *  Awaited before capturing the run's origin session so a fresh chat's first
   *  turn doesn't register the run under an empty owner (the "first prompt
   *  renders empty" bug, which only surfaces under remote-DB latency). */
  ensureSession: () => Promise<string>;
  /** Put typed text back in the composer (a send cancelled before it went out). */
  restoreDraft?: (text: string) => void;
}

/** One send, as `sendMessage`'s caller described it. */
export interface SendRequest {
  message: string;
  model?: string;
  tools?: string[];
  /** Hidden steering text: sent to the crew, never shown in the chat. */
  dispatchSuffix?: string;
  attachments?: string[];
  /** A friendly label shown as the user message instead of `message`. */
  displayAs?: string;
  knowledgeFilePaths?: string[];
  images?: ImageRef[];
}

/**
 * The dispatch guard, held by one send. `release` is a no-op once a cancel has
 * released it, so an unwinding cancelled send never frees a later send's guard.
 */
export interface DispatchLease {
  signal: AbortSignal;
  release: () => void;
}
