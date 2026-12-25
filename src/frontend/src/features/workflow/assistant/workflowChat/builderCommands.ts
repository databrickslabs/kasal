import type { Dispatch, MutableRefObject, SetStateAction } from 'react';
import type { Edge, Node } from 'reactflow';
import TraceService from '../../../../api/execution/TraceService';
import type { useCrewExecutionStore } from '../../../../store/crewExecution';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { Trace } from '../../../../types/execution/trace';
import type { ChatMessage, FlowDraft, WorkflowChatProps } from '../types';
import { extractVariablesFromNodes } from '../utils/canvasVariables';
import { extractJobIdFromCommand, hasCrewContent } from '../utils/chatHelpers';
import {
  appendAndSave,
  appendMessage,
  assistantReply,
  pendingExecution,
  userMessage,
  type SaveChatMessage,
  type SetChatMessages,
} from './builderMessages';
import type { VariableCollection } from './useVariableCollection';

type CrewExecutionControls = Pick<ReturnType<typeof useCrewExecutionStore.getState>,
  'inputMode' | 'setInputMode' | 'setInputVariables' | 'executeCrew' | 'executeFlow'>;

/** Everything sending one composer message needs, as of the render it was sent from. */
export interface BuilderSendContext {
  inputValue: string;
  isLoading: boolean;
  generationTraceId: string | null;
  builderMode: NonNullable<WorkflowChatProps['builderMode']>;
  messages: ChatMessage[];
  nodes: Node[];
  edges: Edge[];
  groupId: string | null;
  sessionId: string;
  selectedModel: string;
  generationTools: string[];
  selectedMcpServers: string[];
  variables: VariableCollection;
  crewExecution: CrewExecutionControls;
  flowRequest: MutableRefObject<AbortController | null>;
  isUserNearBottomRef: MutableRefObject<boolean>;
  setMessages: SetChatMessages;
  saveMessageToBackend: SaveChatMessage;
  setInputValue: (value: string) => void;
  setIsLoading: (isLoading: boolean) => void;
  setCommandHistory: Dispatch<SetStateAction<string[]>>;
  setHistoryIndex: (index: number) => void;
  markPendingExecution: () => void;
  onExecuteCrew?: () => void;
  onFlowGenerated?: (draft: FlowDraft) => void;
  beginGenerationTrace: (jobId: string) => void;
  setGenerationTraceId: (jobId: string | null) => void;
}

const AFFIRMATIVE_ANSWERS = ['yes', 'y', 'yeah', 'sure', 'ok', 'okay'];
const EXECUTION_PROMPT = 'Would you like to execute this crew now?';

interface InputModeCommand { mode: 'dialog' | 'chat'; reply: string }
const DIALOG_MODE: InputModeCommand = {
  mode: 'dialog',
  reply: '✅ Input mode changed to Dialog. When executing workflows with variables, a popup dialog will appear to collect all values at once.',
};
const CHAT_MODE: InputModeCommand = {
  mode: 'chat',
  reply: '✅ Input mode changed to Chat. When executing workflows with variables, I will guide you through providing values one by one in the chat.',
};
export const INPUT_MODE_COMMANDS = new Map<string, InputModeCommand>([
  ['input mode dialog', DIALOG_MODE],
  ['input dialog', DIALOG_MODE],
  ['input mode chat', CHAT_MODE],
  ['input chat', CHAT_MODE],
]);

/** Echo what the user typed into the transcript and clear the composer. */
function postUserMessage(ctx: BuilderSendContext) {
  const message = userMessage(ctx.inputValue);
  ctx.setMessages(prev => [...prev, message]);
  ctx.setInputValue('');
  ctx.saveMessageToBackend(message);
}

/** Run the crew, first asking for its `{variables}` one by one in chat mode. */
function startCrewRun(ctx: BuilderSendContext) {
  const variables = extractVariablesFromNodes(ctx.nodes);
  if (variables.length > 0 && ctx.crewExecution.inputMode === 'chat') {
    const collection = ctx.variables;
    collection.setIsCollectingVariables(true);
    collection.setVariablesToCollect(variables);
    collection.setCollectedVariables({});
    collection.setCurrentVariableIndex(0);
    collection.setPendingExecutionType('crew');
    appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, assistantReply(
      `I need to collect values for ${variables.length} variable${variables.length > 1 ? 's' : ''} in your workflow.\n\nPlease provide a value for **{${variables[0]}}**:`));
  } else if (ctx.onExecuteCrew) {
    appendMessage(ctx.setMessages, pendingExecution(`⏳ Preparing to execute crew...`));
    ctx.onExecuteCrew();
  }
}

async function runWithCollectedVariables(ctx: BuilderSendContext, values: Record<string, string>) {
  const collection = ctx.variables;
  const executionType = collection.pendingExecutionType;
  collection.setIsCollectingVariables(false);
  ctx.crewExecution.setInputVariables(values);
  appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, assistantReply(
    `✅ All variables collected! Executing ${executionType} with:\n${Object.entries(values).map(([k, v]) => `- **{${k}}**: ${v}`).join('\n')}`));
  appendMessage(ctx.setMessages, pendingExecution(`⏳ Preparing to execute ${executionType}...`));
  // Mark this session as expecting a job to start
  ctx.markPendingExecution();
  if (executionType === 'crew') {
    await ctx.crewExecution.executeCrew(ctx.nodes, ctx.edges);
  } else {
    await ctx.crewExecution.executeFlow(ctx.nodes, ctx.edges);
  }
  collection.setVariablesToCollect([]);
  collection.setCollectedVariables({});
  collection.setCurrentVariableIndex(0);
}

/** Store the answer to the variable asked for, then ask the next one or run. */
export async function answerVariable(ctx: BuilderSendContext) {
  const collection = ctx.variables;
  const index = collection.currentVariableIndex;
  const currentVariable = collection.variablesToCollect[index];
  const value = ctx.inputValue.trim();
  postUserMessage(ctx);
  const updatedVariables = { ...collection.collectedVariables, [currentVariable]: value };
  collection.setCollectedVariables(updatedVariables);
  if (index + 1 < collection.variablesToCollect.length) {
    collection.setCurrentVariableIndex(index + 1);
    const nextVariable = collection.variablesToCollect[index + 1];
    appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, assistantReply(`Please provide a value for **{${nextVariable}}**:`));
    return;
  }
  await runWithCollectedVariables(ctx, updatedVariables);
}

/** Whether the last message asked to run the generated crew. */
export function isExecutionPromptResponse(messages: ChatMessage[]): boolean {
  const lastMessage = messages[messages.length - 1];
  return lastMessage?.type === 'assistant' && lastMessage.content.includes(EXECUTION_PROMPT);
}

export function answerExecutionPrompt(ctx: BuilderSendContext) {
  const response = ctx.inputValue.trim().toLowerCase();
  postUserMessage(ctx);
  if (!AFFIRMATIVE_ANSWERS.includes(response)) {
    appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, assistantReply(
      'No problem! The crew is ready whenever you want to execute it. Just type "execute crew" or "ec" when you\'re ready.'));
  } else if (hasCrewContent(ctx.nodes)) {
    startCrewRun(ctx);
  }
}

export function switchInputMode(ctx: BuilderSendContext, command: InputModeCommand) {
  postUserMessage(ctx);
  ctx.crewExecution.setInputMode(command.mode);
  appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, assistantReply(command.reply));
}

export function runFlow(ctx: BuilderSendContext) {
  postUserMessage(ctx);
  ctx.markPendingExecution();
  useUILayoutStore.getState().setAssistantPanelVisible(true);
  window.dispatchEvent(new CustomEvent('executeFlowEvent'));
  appendMessage(ctx.setMessages, pendingExecution('⏳ Preparing to execute flow...'));
}

const isJsonObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === 'object' && value !== null && !Array.isArray(value);

function traceText(output: Trace['output']): string {
  if (typeof output === 'string') return output;
  if (isJsonObject(output)) {
    if (typeof output.agent_execution === 'string' && output.agent_execution) return output.agent_execution;
    if (typeof output.content === 'string' && output.content) return output.content;
  }
  if (output) return JSON.stringify(output, null, 2);
  return '';
}

function showTrace(ctx: BuilderSendContext, trace: Trace, index: number, jobId: string) {
  const content = traceText(trace.output);
  if (!content.trim()) return;
  appendAndSave(ctx.setMessages, ctx.saveMessageToBackend, {
    id: `trace-display-${trace.id}-${index}`,
    type: 'trace',
    content,
    timestamp: new Date(trace.created_at || Date.now()),
    isIntermediate: false,
    eventSource: trace.event_source,
    eventContext: trace.event_context,
    eventType: trace.event_type,
    jobId: jobId || undefined
  });
}

async function showJobTraces(ctx: BuilderSendContext, jobId: string) {
  ctx.setIsLoading(true);
  try {
    const traces = await TraceService.getTraces(jobId);
    if (traces && traces.length > 0) {
      appendMessage(ctx.setMessages, assistantReply(`Showing ${traces.length} execution traces for job ${jobId}:`));
      traces.forEach((trace, index) => showTrace(ctx, trace, index, jobId));
    } else {
      appendMessage(ctx.setMessages, assistantReply(`No execution traces found for job ${jobId}.`));
    }
  } catch {
    appendMessage(ctx.setMessages, assistantReply('Failed to fetch execution traces. Please try again.'));
  } finally {
    ctx.setIsLoading(false);
  }
}

/** "execute crew" / "ec" / "run": show a job's traces when one is named, else run the crew. */
export async function executeCommand(ctx: BuilderSendContext) {
  postUserMessage(ctx);
  const specificJobId = extractJobIdFromCommand(ctx.inputValue);
  if (specificJobId) {
    await showJobTraces(ctx, specificJobId);
    return;
  }
  if (hasCrewContent(ctx.nodes)) {
    startCrewRun(ctx);
    return;
  }
  appendMessage(ctx.setMessages, assistantReply('No crew found. Please create a crew first using natural language.'));
}
