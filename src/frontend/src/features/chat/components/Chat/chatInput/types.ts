import type { MutableRefObject } from 'react';
import type { ImageRef } from '../../../types/chat';
import type { ModelConfigResponse } from '../../../types/dispatcher';

export interface Attachment {
  id: string;
  name: string;
  size: number;
  status: 'uploading' | 'ready' | 'error';
  /** A document goes to the knowledge index; an image is stored whole (assets). */
  kind?: 'file' | 'image';
  path?: string;
  /** Image only: the stored asset's id and measured size. */
  assetId?: string;
  width?: number;
  height?: number;
  error?: string;
}

/** Metadata sent alongside a chat message (e.g. tools the crew should include). */
export interface SendMeta {
  tools?: string[];
  /**
   * Text appended to the DISPATCH payload only (not shown in the chat). Used to
   * steer the crew (e.g. "search the attached knowledge") without cluttering the
   * visible user message.
   */
  dispatchSuffix?: string;
  /** Attached knowledge-file names, shown as chips on the user's message. */
  attachments?: string[];
  /** Attached images (ids + sizes) — the run tells the agents how to place them. */
  images?: ImageRef[];
  /** Attached knowledge-file PATHS — scopes the knowledge search to these files. */
  knowledgeFilePaths?: string[];
}

export interface ChatInputProps {
  onSend: (message: string, meta?: SendMeta) => void;
  disabled?: boolean;
  /** The previous message is still being sent: Send waits, and what is typed stays. */
  sending?: boolean;
  /** Stop waiting for the message that is still being sent. */
  onCancelSending?: () => void;
  /**
   * The typed text, when the parent keeps it. ChatContainer swaps the landing
   * composer for the conversation one when the first message appears; text
   * typed meanwhile has to reach the second composer.
   */
  draftRef?: MutableRefObject<string>;
  /** Changes when the parent rewrote `draftRef` itself: the composer shows it. */
  draftVersion?: number;
  models: ModelConfigResponse[];
  selectedModel: string;
  onModelChange: (model: string) => void;
  /** Active chat session id — pending (uploaded, unsent) attachments persist per session. */
  sessionId?: string | null;
  /** This session owns a crew that is currently running — the Send button becomes Stop. */
  isExecuting?: boolean;
  /** This session is generating a crew — the Send button shows a busy spinner. */
  isGenerating?: boolean;
  /** Stop the running execution (only meaningful while isExecuting). */
  onStopExecution?: () => void;
  /**
   * Memory mode toggle — owned by the parent so it persists across the
   * empty→conversation input swap and remounts.
   *   true            = "Workspace memory": semantic memory on (workspace-scoped)
   *   false (default) = "Session memory": semantic memory off; recall comes only
   *                     from this chat's history (the light-agent preamble).
   */
  memoryEnabled?: boolean;
  onMemoryEnabledChange?: (value: boolean) => void;
  /** A crew/flow loaded from the catalog; when set and the input is empty, the
   *  submit button runs it instead of sending a message. */
  pendingRunLabel?: string;
  onRunPending?: () => void;
  /**
   * Where the composer's pop-up menus open relative to their trigger. The input
   * is centered on the empty/landing screen (room below → 'down') and pinned to
   * the bottom once a conversation starts (no room below → 'up'). Defaults to
   * 'up' for the bottom-pinned case.
   */
  menuPlacement?: 'up' | 'down';
  /**
   * Drop text into the composer without sending it — used by the empty-state
   * suggestion chips. `nonce` changes on every request so re-picking the SAME
   * suggestion (identical text) still re-applies; the value is set, the textarea
   * focused/auto-grown, and the caret moved to the end so the user can edit or
   * just hit Enter.
   */
  prefill?: { text: string; nonce: number };
  /** True for the empty/landing composer — enables the rotating placeholder that
   *  advertises deliverable types (dashboard, presentation, quiz, …). The
   *  conversation composer keeps the stable base placeholder. */
  isLanding?: boolean;
}
