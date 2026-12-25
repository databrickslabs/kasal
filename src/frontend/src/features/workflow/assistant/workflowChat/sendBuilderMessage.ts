import { startPlanGeneration } from '../store/planGenerationStore';
import type { ChatMessage } from '../types';
import { isExecuteCommand, isExecuteFlowCommand } from '../utils/chatHelpers';
import { generateFlowTurn } from '../utils/generateFlowTurn';
import {
  INPUT_MODE_COMMANDS,
  answerExecutionPrompt,
  answerVariable,
  executeCommand,
  isExecutionPromptResponse,
  runFlow,
  switchInputMode,
  type BuilderSendContext,
} from './builderCommands';
import { userMessage } from './builderMessages';
import { isAnsweringVariable } from './useVariableCollection';

export type { BuilderSendContext } from './builderCommands';

const RUN_FLOW_PHRASE = /^\/?run(?:\s+(?:the\s+)?flow)?[.!]?$/i;
const isRunFlowPhrase = (text: string) => RUN_FLOW_PHRASE.test(text.trim());

/** In the Flow Builder, anything but a run command designs the flow from saved crews. */
function isFlowDesignTurn(ctx: BuilderSendContext): boolean {
  return ctx.builderMode === 'flow' && !ctx.variables.isCollectingVariables
    && !isExecuteFlowCommand(ctx.inputValue) && !isRunFlowPhrase(ctx.inputValue);
}

function isRunFlowRequest(ctx: BuilderSendContext): boolean {
  return isExecuteFlowCommand(ctx.inputValue) || (ctx.builderMode === 'flow' && isRunFlowPhrase(ctx.inputValue));
}

function designFlow(ctx: BuilderSendContext) {
  return generateFlowTurn({
    sessionId: ctx.sessionId, inputValue: ctx.inputValue, selectedModel: ctx.selectedModel,
    selectedMcpServers: ctx.selectedMcpServers, selectedTools: ctx.generationTools, nodes: ctx.nodes,
    flowRequest: ctx.flowRequest, setMessages: ctx.setMessages, setInputValue: ctx.setInputValue,
    setIsLoading: ctx.setIsLoading, saveMessageToBackend: ctx.saveMessageToBackend, onFlowGenerated: ctx.onFlowGenerated,
    beginGenerationTrace: ctx.beginGenerationTrace, setGenerationTraceId: ctx.setGenerationTraceId,
  });
}

/** Ask for a crew plan; the request outlives this view and is applied when it completes. */
function designCrew(ctx: BuilderSendContext) {
  const message = userMessage(ctx.inputValue);
  ctx.setMessages(prev => [...prev, message]);
  ctx.setInputValue('');
  ctx.setIsLoading(true);
  // Force scroll to bottom when user sends a message so they always see the response
  ctx.isUserNearBottomRef.current = true;

  startPlanGeneration(ctx.groupId, ctx.sessionId, { message: message.content, model: ctx.selectedModel, tools: ctx.generationTools, mcp_servers: ctx.selectedMcpServers },
    () => ctx.saveMessageToBackend(message), jobId => {
      const anchor: ChatMessage = { id: `generation-trace-${jobId}`, type: 'trace', jobId, content: 'Design activity', timestamp: new Date() };
      ctx.setMessages(prev => prev.some(existing => existing.id === anchor.id) ? prev : [...prev, anchor]);
      void ctx.saveMessageToBackend(anchor);
    });
}

/** The chat commands, in the order they claim a message; anything else designs a crew. */
async function runBuilderCommand(ctx: BuilderSendContext) {
  const inputModeCommand = INPUT_MODE_COMMANDS.get(ctx.inputValue.trim().toLowerCase());
  if (isAnsweringVariable(ctx.variables)) {
    await answerVariable(ctx);
  } else if (isExecutionPromptResponse(ctx.messages)) {
    answerExecutionPrompt(ctx);
  } else if (inputModeCommand) {
    switchInputMode(ctx, inputModeCommand);
  } else if (isRunFlowRequest(ctx)) {
    runFlow(ctx);
  } else if (isExecuteCommand(ctx.inputValue)) {
    await executeCommand(ctx);
  } else {
    designCrew(ctx);
  }
}

/** Send what is in the composer. */
export async function sendBuilderMessage(ctx: BuilderSendContext) {
  if (!ctx.inputValue.trim() || ctx.isLoading || ctx.generationTraceId) return;

  if (isFlowDesignTurn(ctx)) {
    await designFlow(ctx);
    return;
  }

  // Push to command history
  ctx.setCommandHistory(prev => [...prev, ctx.inputValue]);
  ctx.setHistoryIndex(-1);
  await runBuilderCommand(ctx);
}
