/**
 * Render a task's output: surface previewable content in the preview pane
 * (scoped to the owning session) and append a concise chat message. Shared by
 * the live SSE stream and the REST polling fallback.
 *
 * NOTE: this intentionally does NOT auto-complete the execution on a timer.
 * The crew keeps running in the UI (appending each task's output to the
 * preview) until the real completion/error arrives — via SSE or, when the
 * Databricks Apps HTTP/2 proxy kills SSE, via the polling fallback's
 * 'jobCompleted'/'jobFailed' window events.
 */
import type { ChatMessage } from '../../types/chat';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { rememberTaskOutputMessage, useExecutionStore } from '../../store/executionStore';
import { parsePreviewContent } from '../../utils/preview';
import { cleanTaskLabel, summarizeTaskOutput } from '../../utils/taskChatRendering';
import { postAssistantMessage } from './runStreamBook';

type Preview = ReturnType<typeof parsePreviewContent>;

/** The output may be JSON with a "content" field wrapping the actual result. */
export function unwrapTaskContent(output: string): string {
  try {
    const parsed = typeof output === 'string' && output.trim().startsWith('{')
      ? JSON.parse(output) as Record<string, unknown>
      : null;
    if (parsed?.content && typeof parsed.content === 'string') return parsed.content;
  } catch { /* not JSON, use raw */ }
  return output;
}

/**
 * A UI document renders as a dashboard in the PREVIEW pane of the session that
 * owns the run.
 *
 * NOT persisted per task output: each PUT re-uploaded the full artifact
 * (multi-100KB surfaces) mid-run. Durable persistence happens ONCE at
 * completion (executionStore.completeExecution) — and after a mid-run refresh
 * the deliverable derives from execution.result anyway.
 */
function routeTaskPreview(preview: Preview, ownerSession: string | null): void {
  if (!preview) return;
  const execState = useExecutionStore.getState();
  if (useSessionStore.getState().currentSessionId === ownerSession) {
    execState.setPreviewContent(preview);
  } else if (ownerSession) {
    // This run's session is off screen — park the preview into ITS snapshot
    // (not the live slot, which belongs to whatever's on screen now) so it's
    // there on switch-back. Without this the preview reached only IndexedDB
    // and a later null-preview completion snapshot hid it.
    execState.stashSessionPreview(ownerSession, preview);
  }
}

/**
 * Whether the task's chat body would be a second copy of what is on screen.
 *
 * - Its tokens already streamed into a bubble: completeExecution finalizes that
 *   bubble in place (see `streamBubbleId` there). When nothing streamed (streaming
 *   off, a non-streaming model, or the owner session off screen) the body is the
 *   only copy and posts.
 * - The run already finalized: its final answer is on screen, and a
 *   task_completed event without a DB id escapes trace de-dupe and can land
 *   after completion, printing a second time below the copy being read.
 */
function taskBodyIsRedundant(jobId: string | undefined): boolean {
  if (!jobId) return false;
  const execState = useExecutionStore.getState();
  const alreadyStreamed = execState.hasStreamedTaskText(jobId);
  const runFinalized = execState.isRunFinalized(jobId);
  return alreadyStreamed || runFinalized;
}

interface TaskBody {
  taskName: string;
  chatBody: string;
  displayContent: string;
  alreadyHeaded: boolean;
}

/**
 * The chat line for a task body.
 *
 * No label prefix when task_started already posted a header above this task's
 * streamed tokens: repeating it is what produced
 * "**<80 chars of prompt>** — <the same prompt again>".
 *
 * Carries the uncapped text when this line is a PREVIEW (summarizeTaskOutput
 * capped it), and ChatMessage renders the uncapped text directly. It gets the
 * SAME header as the preview — without that, showing the full text dropped the
 * "**Task** — " prefix off every un-headed line.
 */
function taskBodyMessage({ taskName, chatBody, displayContent, alreadyHeaded }: TaskBody): {
  msg: string;
  extra: Partial<ChatMessage> | undefined;
} {
  const withHeader = (text: string) =>
    alreadyHeaded ? text : `**${cleanTaskLabel(taskName)}** — ${text}`;
  const msg = withHeader(chatBody);
  const capped = chatBody !== displayContent.trim();
  const extra = capped ? { fullContent: withHeader(displayContent.trim()) } : undefined;
  return { msg, extra };
}

/**
 * Raw task output (HTML dumps, status pings like "Calling tools.", or echoed
 * task descriptions) clutters the chat; the real content lives in the preview
 * pane, so the chat gets a concise body.
 */
export function renderTaskOutput(
  headedTasks: ReadonlySet<string>,
  taskName: string,
  output: string,
  ownerSession: string | null,
  jobId?: string,
): void {
  const displayContent = unwrapTaskContent(output);
  const preview = parsePreviewContent(displayContent);
  routeTaskPreview(preview, ownerSession);

  const chatBody = summarizeTaskOutput(displayContent, preview, taskName);
  if (chatBody === null || taskBodyIsRedundant(jobId)) return;

  const { msg, extra } = taskBodyMessage({
    taskName, chatBody, displayContent, alreadyHeaded: headedTasks.has(taskName),
  });
  const messageId = postAssistantMessage(ownerSession, msg, extra);
  // This line is a PREVIEW when the output was long enough to cap. Register it
  // so completion replaces THIS message with the full answer instead of hunting
  // for it by prefix-matching the on-screen list — a scan that kept missing
  // (trace pills crowding its window; a backgrounded session's messages never
  // entering the in-memory array at all) and left the capped line sitting
  // above a second, complete copy.
  if (jobId && messageId) rememberTaskOutputMessage(jobId, messageId);
}
