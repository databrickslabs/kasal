/**
 * Render a single trace event (tool pill / memory / task header / task output)
 * into the chat.
 *
 * Deduped by trace DB id so the live SSE stream and the REST polling fallback
 * never render the same trace twice. This is THE seam that lets memory + Genie
 * + tool traces appear in chat even when SSE is dead (Databricks Apps), exactly
 * like crew-mode Job History does via polling.
 */
import { useExecutionStore } from '../../store/executionStore';
import { buildTraceEntry, type TraceEntry } from '../../utils/traceActivity';
import { taskHeaderLabel } from '../../utils/taskChatRendering';
import { postAssistantMessage, updateAssistantMessage, type RunStreamBook, type TracePill } from './runStreamBook';
import { renderTaskOutput } from './taskOutput';

type TraceData = Record<string, unknown> | undefined;

interface TraceContext {
  message: string;
  data: TraceData;
  jobId: string | undefined;
  ownerSession: string | null;
}

/** False when this trace's DB id has already been rendered. */
function claimTrace(seenTraceIds: Set<number>, data: TraceData): boolean {
  const traceId = data?.id;
  if (typeof traceId !== 'number') return true;
  if (seenTraceIds.has(traceId)) return false;
  seenTraceIds.add(traceId);
  return true;
}

/**
 * Attribute a trace to the session that STARTED its job (from job_id), not the
 * session currently on screen — so a still-running run's output never lands in
 * the session you switched to.
 */
function ownerSessionOf(book: RunStreamBook, jobId: string | undefined): string | null {
  return (jobId && book.jobOwners.get(jobId)) ||
    useExecutionStore.getState().executionOwnerSessionId;
}

function traceTaskName(data: TraceData, fallback: string): string {
  const metadata = data?.trace_metadata as Record<string, unknown> | undefined;
  return (metadata?.task_name as string) || (data?.event_context as string) || fallback;
}

/**
 * Already have a pill for this key. The tool_result is the richer event (has
 * duration + content), so promote the pill to it; drop any later tool_call for
 * an already-resolved key.
 *
 * Re-send resultType too: the persistence layer OVERWRITES generation_result
 * with packExtras(updates), so omitting resultType would drop it from the
 * stored row — and on refresh the promoted tool step would no longer be a
 * 'trace' (its context vanishes from the run activity). Keeping it here makes
 * the tool context survive a reload (it's restored from the persisted message,
 * not just live).
 */
function promoteTracePill(
  book: RunStreamBook,
  key: string,
  existing: TracePill,
  trace: TraceEntry,
  ownerSession: string | null,
): void {
  if (trace.kind !== 'tool_result' || existing.resolved) return;
  updateAssistantMessage(ownerSession, existing.messageId, { resultType: 'trace', resultData: trace });
  book.tracePills.set(key, { messageId: existing.messageId, resolved: true });
}

/**
 * The run-activity timeline (preview pane) is derived from these trace
 * messages — see `runActivitySteps`. tool_result traces carry the step's label
 * / query / context the agent pulled in.
 */
function renderTraceEntry(book: RunStreamBook, trace: TraceEntry, ownerSession: string | null): void {
  const key = trace.matchKey;
  const existing = key ? book.tracePills.get(key) : undefined;
  if (key && existing) {
    promoteTracePill(book, key, existing, trace, ownerSession);
    return;
  }
  const id = postAssistantMessage(ownerSession, '', { resultType: 'trace', resultData: trace });
  if (key) book.tracePills.set(key, { messageId: id, resolved: trace.kind === 'tool_result' });
}

/**
 * task_started announces WHO is about to work, BEFORE their tokens stream.
 * Previously this event was dropped as noise and the only identity in the chat
 * came from task_completed — i.e. after everything that task had already
 * streamed, so a crew read as one wall of text followed by a stack of labels.
 * Closing the open bubble here is what keeps the next task's tokens under its
 * own header.
 */
function postTaskHeader(book: RunStreamBook, { data, jobId, ownerSession }: TraceContext): void {
  const taskName = traceTaskName(data, '');
  const label = taskHeaderLabel((data?.event_source as string) || '', taskName);
  if (!label || !jobId) return;
  // One header per task; a re-delivered trace (SSE + poller) must not split
  // the bubble again mid-answer.
  if (book.taskHeaders.get(jobId) === label) return;
  book.taskHeaders.set(jobId, label);
  book.headedTasks.add(taskName);
  useExecutionStore.getState().closeStreamBubble(jobId);
  postAssistantMessage(ownerSession, `**${label}**`);
}

/** task_completed carries a task's full output — render it (preview + chat). */
function renderTaskCompleted(book: RunStreamBook, { message, data, jobId, ownerSession }: TraceContext): void {
  const taskName = traceTaskName(data, 'Task');
  const rawOutput = data?.output ?? data?.result ?? message;
  const taskOutput = typeof rawOutput === 'string' ? rawOutput : JSON.stringify(rawOutput);
  renderTaskOutput(book.headedTasks, taskName, taskOutput, ownerSession, jobId);
}

/** Task lifecycle events that render beyond their trace entry, by event_type. */
const TASK_EVENT_RENDERERS = new Map<unknown, (book: RunStreamBook, ctx: TraceContext) => void>([
  ['task_started', postTaskHeader],
  ['task_completed', renderTaskCompleted],
]);

export function renderTrace(book: RunStreamBook, message: string, data?: Record<string, unknown>): void {
  if (!claimTrace(book.seenTraceIds, data)) return;
  const jobId = data?.job_id as string | undefined;
  const ownerSession = ownerSessionOf(book, jobId);

  const trace = buildTraceEntry(message, data);
  if (trace) renderTraceEntry(book, trace, ownerSession);

  TASK_EVENT_RENDERERS.get(data?.event_type)?.(book, { message, data, jobId, ownerSession });
}
