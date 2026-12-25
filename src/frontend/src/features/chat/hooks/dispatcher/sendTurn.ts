/**
 * One ChatMode send, step by step: take the dispatch guard, bind the turn to
 * its REAL session, post the user message and the assistant placeholder, call
 * the dispatcher, then write the answer and start what it asks for.
 */
import type { MutableRefObject } from 'react';
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useChatEffortStore } from '../../../../store/chatEffort';
import { logger } from '../../../../utils/logger';
import { dispatch } from '../../api/dispatcher';
import { useExecutionStore } from '../../store/executionStore';
import { reconcileSelectedSkills } from '../../store/skillSelection';
import type { ChatMessage } from '../../types/chat';
import type { DispatchResult, DispatchRunSettings, GenerationCompleteData } from '../../types/dispatcher';
import { generateId } from '../../utils/markdown';
import { postModelSelection } from '../../utils/modelSelectionStep';
import { runDispatchFollowUps } from './dispatchFollowUps';
import { crewToGenerationData, getAssistantResponse, getResultType } from './dispatchResult';
import type { DispatchLease, SendRequest, UseDispatcherOptions } from './types';

const log = logger.createChild('dispatcher');

/** Typed text that runs the last generated crew without a round-trip. */
const LOCAL_RUN_COMMANDS = new Set(['ec', 'execute crew', 'run crew', 'start crew']);

const CANCELLED_AFTER_SEND =
  'Cancelled here. The request may already have reached the server, so a run it started can still finish; it would appear under Activity > Executions.';

export interface SendTurnDeps {
  options: UseDispatcherOptions;
  /** Takes the dispatch guard, or returns null when another send holds it. */
  tryBeginDispatch: () => DispatchLease | null;
  /** The last generated crew, for the "ec" / "execute crew" command. */
  lastGeneratedRef: MutableRefObject<GenerationCompleteData | null>;
}

/** A send past its session bind: everything the dispatch and its answer need. */
interface Turn {
  request: SendRequest;
  options: UseDispatcherOptions;
  originSessionId: string;
  assistantId: string;
  userMessageSaved: Promise<string>;
  skipContinuation: boolean;
}

type ExecutionState = ReturnType<typeof useExecutionStore.getState>;

/** Typed text quoted back, so a message that could not be sent can be copied. */
const quoteBack = (text: string) => text.split('\n').map((line) => `> ${line}`).join('\n');

const shownText = (request: SendRequest) => request.displayAs || request.message;

const notice = (text: string) => useSessionStore.getState().addNotice(text);

/**
 * Bind the send to its REAL session before any other work, so every write
 * targets it even if the user switches sessions during the dispatch call. On
 * the FIRST turn of a fresh chat the session is created lazily and the current
 * id stays null until the create POST returns — a window that's effectively
 * zero locally (SQLite) but wide on Databricks Apps' remote Postgres. Binding
 * too early registered the run under an empty owner, so its completed result
 * never rendered ("first prompt empty, second works").
 *
 * A failed create (a 5xx, an expired token) releases the guard — holding it
 * made every later send return at the guard until the page was reloaded — and
 * quotes the text back (the composer already cleared). Shown, never stored:
 * addMessage would create a session just to hold it.
 */
async function bindOriginSession(
  request: SendRequest,
  options: UseDispatcherOptions,
  lease: DispatchLease,
): Promise<{ sessionId: string } | null> {
  try {
    return { sessionId: await options.ensureSession() };
  } catch (error) {
    lease.release();
    const reason = error instanceof Error ? error.message : 'Unknown error';
    notice(
      `Your message could not be sent because the conversation could not be created (${reason}). Please send it again:\n\n${quoteBack(shownText(request))}`,
    );
    return null;
  }
}

/** Cancelled while the conversation was being created: nothing was saved or
 *  sent, so the text goes back where it was typed. */
function returnCancelledDraft(request: SendRequest, options: UseDispatcherOptions): void {
  if (!request.displayAs && options.restoreDraft) options.restoreDraft(request.message);
  else notice(`Not sent:\n\n${quoteBack(shownText(request))}`);
}

/** "ec" / "execute crew" runs the last generated crew locally. True when it did. */
function runLastGeneratedLocally(request: SendRequest, deps: SendTurnDeps): boolean {
  const { options, lastGeneratedRef } = deps;
  const lastGenerated = lastGeneratedRef.current;
  if (!LOCAL_RUN_COMMANDS.has(request.message.toLowerCase().trim())) return false;
  if (!lastGenerated || !options.onExecuteGenerated) return false;
  options.addMessage('user', request.message);
  options.onExecuteGenerated(lastGenerated);
  return true;
}

function userMessageExtras({ attachments, images }: SendRequest): Partial<ChatMessage> | undefined {
  if (!attachments?.length && !images?.length) return undefined;
  return {
    ...(attachments?.length ? { attachments } : {}),
    ...(images?.length ? { images } : {}),
  };
}

/** A one-turn "leave the held conversation" flag, read and cleared. */
function consumeSkipContinuation(): boolean {
  const { skipContinuation } = useExecutionStore.getState();
  if (skipContinuation) useExecutionStore.getState().setSkipContinuation(false);
  return skipContinuation;
}

function openTurn(request: SendRequest, options: UseDispatcherOptions, originSessionId: string): Turn {
  // Show a friendly label (e.g. "Open crew: X" from the library rail) while
  // still dispatching the real command/message.
  const userMessageSaved = options.saveUserMessage(originSessionId, shownText(request), userMessageExtras(request));
  const assistantId = generateId();
  // NO text: `isStreaming` already renders the typing dots, and the run
  // activity above it says "Thinking" / "Working…" in its header. A word here
  // also outlived the turn: an orphaned placeholder (not every path rewrites
  // it) kept "Thinking..." under a finished answer forever. With no text, an
  // orphan renders as nothing.
  options.addMessage('assistant', '', { id: assistantId, isStreaming: true });
  return { request, options, originSessionId, assistantId, userMessageSaved, skipContinuation: consumeSkipContinuation() };
}

/** Write to the turn's own session even if the user switched away meanwhile. */
function writeAssistant(turn: Turn, updates: Partial<ChatMessage>): void {
  if (turn.originSessionId) {
    turn.options.updateMessageInTargetSession(turn.originSessionId, turn.assistantId, updates);
  } else {
    turn.options.updateMessage(turn.assistantId, updates);
  }
}

/**
 * ChatMode run settings: the backend auto-executes the generated crew with the
 * chat's own memory scope + attached data sources, so the run survives a
 * session switch before the plan finishes.
 */
function buildRunSettings(
  turn: Turn,
  context: { userMessageId: string; execState: ExecutionState; skills: string[] },
): DispatchRunSettings {
  const { execState } = context;
  return {
    // ChatMode runs the generated crew on the backend (the crew canvas runs it
    // via Play, so it omits this and defaults false).
    auto_execute: true,
    execution_effort: useChatEffortStore.getState().settings,
    session_id: turn.originSessionId || undefined,
    user_message_id: context.userMessageId,
    memory_workspace_scope: execState.workspaceMemory,
    disable_memory: !execState.memoryEnabled,
    mcp_servers: execState.selectedMcpServers,
    // Agent Bricks endpoints picked in the chat "+": the backend equips the
    // auto-executed crew's AgentBricksTool with them.
    agentbricks_endpoints: execState.selectedAgentBricksEndpoints,
    // Files attached in THIS turn scope the knowledge search to them
    // (group-wide search otherwise picks a wrong file).
    knowledge_file_paths: turn.request.knowledgeFilePaths,
    // Images attached in THIS turn: the agents are told how to place them.
    image_assets: turn.request.images,
    // Skills picked in the chat "+", attached to every agent of the run.
    skills: context.skills,
    // Direct chat uses the light assistant; crew design lives in Agent Builder.
    chat_mode_type: 'chat',
    prefer_existing: execState.preferExisting,
    // Present only when the user has just left a held conversation: the
    // backend default is true, so carrying it always would say nothing.
    ...(turn.skipContinuation ? { allow_continuation: false } : {}),
  };
}

/** Request the dispatch. Marks `sent` once the request is going out. */
async function requestDispatch(turn: Turn, lease: DispatchLease, markSent: () => void): Promise<DispatchResult> {
  const userMessageId = await turn.userMessageSaved;
  // Read at dispatch time so the values reflect the user's current choices.
  const execState = useExecutionStore.getState();
  // Reconcile the persisted skill selection against what the workspace still
  // offers — a skill deleted, disabled, or promoted to always-on since it was
  // picked would otherwise ride along silently (the backend drops unknown
  // names with only a server-side warning). No request when nothing is picked.
  const skills = await reconcileSelectedSkills();
  if (lease.signal.aborted) throw new Error('Cancelled before it was sent');
  markSent();
  const { request } = turn;
  return dispatch(
    request.message + (request.dispatchSuffix || ''),
    request.model,
    request.tools,
    buildRunSettings(turn, { userMessageId, execState, skills }),
    request.message,
    lease.signal,
  );
}

/** A non-streaming crew becomes GenerationCompleteData, remembered for "ec". */
function resultDataFor(
  result: DispatchResult,
  resultType: string | undefined,
  lastGeneratedRef: SendTurnDeps['lastGeneratedRef'],
): unknown {
  if (resultType !== 'generation_complete' || !result.generation_result) return result.generation_result;
  const genData = crewToGenerationData(result.generation_result);
  log.info('crewToGenerationData — agents:', genData.agents.length, 'tasks:', genData.tasks.length);
  if (genData.agents.length > 0 || genData.tasks.length > 0) lastGeneratedRef.current = genData;
  return genData;
}

function applyDispatchResult(result: DispatchResult, turn: Turn, deps: SendTurnDeps): void {
  // Auto's pick joins the run activity before the answer streams in.
  postModelSelection(result.model_selection, turn.originSessionId);
  const content = getAssistantResponse(result);
  const resultType = getResultType(result);
  // Keys only — pretty-printing the ENTIRE generation_result (multi-100KB A2UI
  // payloads) just to slice a log sample was a per-dispatch CPU tax.
  const gen = result.generation_result;
  log.info('intent:', result.dispatcher.intent, 'resultType:', resultType,
    'generation_result keys:', gen ? Object.keys(gen as Record<string, unknown>) : 'null');
  const resultData = resultDataFor(result, resultType, deps.lastGeneratedRef);
  writeAssistant(turn, { content, isStreaming: false, intent: result.dispatcher.intent, resultType, resultData });
  runDispatchFollowUps(result, { options: turn.options, originSessionId: turn.originSessionId, resultType });
}

/** Aborting the request does not stop the server, which may still build and run the crew. */
function failureContent(error: unknown, aborted: boolean, sent: boolean): string {
  if (!aborted) return `Failed to process your request: ${error instanceof Error ? error.message : 'Unknown error'}`;
  return sent ? CANCELLED_AFTER_SEND : 'Cancelled before it was sent.';
}

async function dispatchTurn(turn: Turn, deps: SendTurnDeps, lease: DispatchLease): Promise<void> {
  // Whether the request went out: a cancel after it may still start a run.
  let sent = false;
  try {
    const result = await requestDispatch(turn, lease, () => {
      sent = true;
    });
    applyDispatchResult(result, turn, deps);
  } catch (error) {
    writeAssistant(turn, { content: failureContent(error, lease.signal.aborted, sent), isStreaming: false });
  } finally {
    lease.release();
  }
}

/** Send one message through the dispatcher. Never drops typed text. */
export async function sendTurn(request: SendRequest, deps: SendTurnDeps): Promise<void> {
  const lease = deps.tryBeginDispatch();
  if (!lease) {
    // The composer waits for the dispatch; a send that gets here anyway (Build
    // instead, a library load) is shown back, never dropped.
    notice(
      `Your message was not sent because the previous one is still being sent. Please send it again when it has gone:\n\n${quoteBack(shownText(request))}`,
    );
    return;
  }
  const bound = await bindOriginSession(request, deps.options, lease);
  if (!bound) return;
  if (lease.signal.aborted) {
    returnCancelledDraft(request, deps.options);
    return;
  }
  if (runLastGeneratedLocally(request, deps)) {
    lease.release();
    return;
  }
  await dispatchTurn(openTurn(request, deps.options, bound.sessionId), deps, lease);
}
