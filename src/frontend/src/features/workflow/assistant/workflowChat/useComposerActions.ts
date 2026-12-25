import type { KeyboardEvent, MutableRefObject } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { useCrewExecutionStore } from '../../../../store/crewExecution';
import { improveChatPrompt } from '../../../chat/api/prompt';
import type { useChatSession } from '../hooks/useChatSession';
import type { ChatMessage } from '../types';
import type { BuilderSendContext } from './builderCommands';
import type { SetChatMessages } from './builderMessages';
import { sendBuilderMessage } from './sendBuilderMessage';
import { conversationNavigation } from './sessionHistory';
import type { ComposerDraft } from './useComposerDraft';
import type { CrewGeneration } from './useCrewGeneration';
import type { GenerationCapabilities } from './useGenerationCapabilities';
import type { SlashMenu } from './useSlashMenu';
import type { VariableCollection } from './useVariableCollection';
import type { ResolvedWorkflowChatProps } from './workflowChatModel';

export interface ComposerActionsOptions {
  props: ResolvedWorkflowChatProps;
  composer: ComposerDraft;
  slash: SlashMenu;
  variables: VariableCollection;
  session: ReturnType<typeof useChatSession>;
  capabilities: GenerationCapabilities;
  messages: ChatMessage[];
  setMessages: SetChatMessages;
  executingJobId: string | null;
  markPendingExecution: () => void;
  isUserNearBottomRef: MutableRefObject<boolean>;
  generation: CrewGeneration;
  setShowSessionList: (open: boolean) => void;
}

type CrewExecutionControls = BuilderSendContext['crewExecution'];

function sendContext(o: ComposerActionsOptions, crewExecution: CrewExecutionControls): BuilderSendContext {
  const { props, composer, capabilities, generation } = o;
  return {
    inputValue: composer.inputValue, isLoading: composer.isLoading, generationTraceId: generation.generationTraceId,
    builderMode: props.builderMode, messages: o.messages, nodes: props.nodes, edges: props.edges,
    groupId: capabilities.groupId, sessionId: o.session.sessionId, selectedModel: props.selectedModel,
    generationTools: capabilities.generationTools, selectedMcpServers: capabilities.selectedMcpServers,
    variables: o.variables, crewExecution, flowRequest: composer.flowRequest, isUserNearBottomRef: o.isUserNearBottomRef,
    setMessages: o.setMessages, saveMessageToBackend: o.session.saveMessageToBackend,
    setInputValue: composer.setInputValue, setIsLoading: composer.setIsLoading,
    setCommandHistory: composer.setCommandHistory, setHistoryIndex: composer.setHistoryIndex,
    markPendingExecution: o.markPendingExecution, onExecuteCrew: props.onExecuteCrew, onFlowGenerated: props.onFlowGenerated,
    beginGenerationTrace: generation.beginGenerationTrace, setGenerationTraceId: generation.setGenerationTraceId,
  };
}

/** Where ArrowUp/ArrowDown move in the sent-message history, if anywhere. */
export function historyStep(key: string, history: string[], index: number): { index: number; value: string } | null {
  if (key === 'ArrowUp' && history.length > 0) {
    const newIndex = index === -1 ? history.length - 1 : Math.max(0, index - 1);
    return { index: newIndex, value: history[newIndex] };
  }
  if (key === 'ArrowDown' && index !== -1) {
    if (index >= history.length - 1) return { index: -1, value: '' };
    return { index: index + 1, value: history[index + 1] };
  }
  return null;
}

/** Rewrite the draft with AI. A late rewrite never replaces newer typing or another canvas's input. */
function promptImprover(composer: ComposerDraft, executingJobId: string | null, selectedModel: string) {
  const { inputValue, isLoading, isImproving, improveRequest, currentDraft, inputRef } = composer;
  const canImprove = Boolean(inputValue.trim()) && !inputValue.trim().startsWith('/') && !isLoading && !executingJobId && !isImproving;
  const handleImprovePrompt = async () => {
    if (!canImprove) return;
    const draft = inputValue;
    const request = ++improveRequest.current;
    composer.setIsImproving(true);
    try {
      const improved = await improveChatPrompt(draft.trim(), selectedModel);
      // A late rewrite must never replace a newer draft or another canvas's input.
      if (improved && request === improveRequest.current && currentDraft.current === draft && inputRef.current) {
        composer.setInputValue(improved);
        inputRef.current.focus();
      }
    } finally {
      if (request === improveRequest.current) composer.setIsImproving(false);
    }
  };
  return { canImprove, handleImprovePrompt };
}

/** What the composer's keys and buttons do. */
export function useComposerActions(options: ComposerActionsOptions) {
  const { composer, slash, props, session, executingJobId } = options;
  const crewExecution = useCrewExecutionStore(useShallow(s => ({
    setInputMode: s.setInputMode, inputMode: s.inputMode, setInputVariables: s.setInputVariables, executeCrew: s.executeCrew, executeFlow: s.executeFlow })));
  const handleSendMessage = () => sendBuilderMessage(sendContext(options, crewExecution));

  const handleKeyPress = (e: KeyboardEvent) => {
    e.stopPropagation();
    if (slash.handleSlashKey(e)) return;
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      handleSendMessage();
      return;
    }
    const step = historyStep(e.key, composer.commandHistory, composer.historyIndex);
    if (step) {
      e.preventDefault();
      composer.setHistoryIndex(step.index);
      composer.setInputValue(step.value);
    }
  };

  const isSendMode = composer.inputValue.trim().length > 0;
  const isActionDisabled = composer.isLoading || !!executingJobId || !isSendMode;
  const navigation = conversationNavigation({
    layout: props.layout, builderMode: props.builderMode, startNewChat: session.startNewChat,
    loadSessionMessages: session.loadSessionMessages, setShowSessionList: options.setShowSessionList,
  });
  return {
    handleSendMessage, handleKeyPress, isActionDisabled, ...navigation,
    ...promptImprover(composer, executingJobId, props.selectedModel),
  };
}

export type ComposerActions = ReturnType<typeof useComposerActions>;
