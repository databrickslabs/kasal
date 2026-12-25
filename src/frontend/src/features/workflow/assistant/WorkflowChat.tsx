import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { getDefaultModel } from '../../../config/defaultModel';
import { useThemeStore } from '../../../store/theme';
import { useUILayoutStore } from '../../../store/uiLayout';
import { useChatMessagesStore, deduplicateMessages } from './store/chatMessagesStore';
import { useChatSession } from './hooks/useChatSession';
import { useExecutionMonitoring } from './hooks/useExecutionMonitoring';
import { useKnowledgeUploadWiring } from './hooks/useKnowledgeUploadWiring';
import type { KnowledgeFileUploadHandle } from './KnowledgeFileUpload';
import type { WorkflowChatProps, ChatMessage } from './types/index';
import { composerPalette } from './workflowChat/composerPalette';
import { useCanvasLayoutManager } from './workflowChat/useCanvasLayoutManager';
import { useComposerActions } from './workflowChat/useComposerActions';
import { useComposerDraft } from './workflowChat/useComposerDraft';
import { useComposerEffects } from './workflowChat/useComposerEffects';
import { useCrewGeneration } from './workflowChat/useCrewGeneration';
import { useGenerationCapabilities } from './workflowChat/useGenerationCapabilities';
import { useMessageScroll } from './workflowChat/useMessageScroll';
import { useModelOptions } from './workflowChat/useModelOptions';
import { usePlanActivityAnchors } from './workflowChat/usePlanGeneration';
import { useSlashMenu } from './workflowChat/useSlashMenu';
import { useStopExecution } from './workflowChat/useStopExecution';
import { useVariableCollection } from './workflowChat/useVariableCollection';
import type { ResolvedWorkflowChatProps } from './workflowChat/resolvedProps';
import type { WorkflowChatModel } from './workflowChat/workflowChatModel';
import { CanvasWorkflowChat, PanelWorkflowChat } from './workflowChat/WorkflowChatLayouts';

/** The session's messages, and a setter that always builds on the latest stored ones. */
function useSessionMessages(sessionId: string) {
  const { setMessages: setZustandMessages, setCurrentSession } = useChatMessagesStore(useShallow(s => ({
    setMessages: s.setMessages, setCurrentSession: s.setCurrentSession })));

  // Subscribe to raw session messages via selector — this guarantees re-renders
  // when addMessage() is called from useExecutionMonitoring or any other source.
  // Previously, destructuring only methods from useChatMessagesStore() did not create
  // a data subscription, so the component could miss re-renders on message updates.
  const rawSessionMessages = useChatMessagesStore(
    state => state.messagesBySession[sessionId]
  );
  const messages = useMemo(
    () => deduplicateMessages(rawSessionMessages || []),
    [rawSessionMessages]
  );

  // Set current session in Zustand store when sessionId changes
  useEffect(() => {
    if (sessionId) {
      setCurrentSession(sessionId);
    }
  }, [sessionId, setCurrentSession]);

  // Create a Zustand-compatible setMessages function
  // CRITICAL: Read latest state from Zustand store (getState()) instead of the
  // render-time `messages` snapshot to avoid stale closure bugs.  When multiple
  // setMessages calls happen in the same render cycle (e.g. adding user prompt
  // then assistant response), using the render snapshot causes earlier messages
  // to be silently overwritten because each call reads the same stale array.
  const setMessages = useCallback((updater: React.SetStateAction<ChatMessage[]>) => {
    if (typeof updater === 'function') {
      const currentMessages = useChatMessagesStore.getState().messagesBySession[sessionId] || [];
      const newMessages = updater(currentMessages);
      setZustandMessages(sessionId, newMessages);
    } else {
      setZustandMessages(sessionId, updater);
    }
  }, [sessionId, setZustandMessages]);

  return { messages, setMessages };
}

/** The conversation on screen: its session, generation settings, messages and running job. */
function useBuilderSession(props: ResolvedWorkflowChatProps) {
  const session = useChatSession(props.providedChatSessionId);
  const capabilities = useGenerationCapabilities(session.sessionId, props.builderMode, props.selectedTools);
  const visibleSessionRef = useRef(props.providedChatSessionId || session.sessionId);
  visibleSessionRef.current = props.providedChatSessionId || session.sessionId;
  const { messages, setMessages } = useSessionMessages(session.sessionId);
  usePlanActivityAnchors(capabilities.planActivity, setMessages);
  const monitoring = useExecutionMonitoring(session.sessionId, session.saveMessageToBackend, setMessages);
  return { session, capabilities, visibleSessionRef, messages, setMessages, monitoring };
}

/** The builder assistant's state and behaviour, in the order its effects must run. */
function useWorkflowChat(props: ResolvedWorkflowChatProps): WorkflowChatModel {
  const composer = useComposerDraft(props.providedChatSessionId, props.builderMode, props.layout);
  const dark = useThemeStore(state => state.isDarkMode);
  const [showSessionList, setShowSessionList] = useState(false);
  const modelOptions = useModelOptions(props.selectedModel, props.setSelectedModel);
  const slash = useSlashMenu(composer.setInputValue, composer.inputRef);
  const variables = useVariableCollection();
  // Lets the composer's "+" menu open the knowledge-file picker, whose input
  // and chips live inside KnowledgeFileUpload.
  const knowledgeUploadRef = useRef<KnowledgeFileUploadHandle>(null);
  const knowledgeUploadWiring = useKnowledgeUploadWiring();
  const { chatPanelSide, setChatPanelSide } = useUILayoutStore(useShallow(s => ({ chatPanelSide: s.chatPanelSide, setChatPanelSide: s.setChatPanelSide })));
  const { session, capabilities, visibleSessionRef, messages, setMessages, monitoring } = useBuilderSession(props);
  const { executingJobId } = monitoring;
  const saveMessageToBackend = session.saveMessageToBackend;
  useStopExecution(props.layout, props.builderMode, executingJobId);
  const layoutManagerRef = useCanvasLayoutManager(props.isVisible);
  const scroll = useMessageScroll(session.sessionId, props.layout, messages);
  useComposerEffects({ inputRef: composer.inputRef, isLoading: composer.isLoading, isVisible: props.isVisible,
    onLoadingStateChange: props.onLoadingStateChange, setInputValue: composer.setInputValue, setMessages, saveMessageToBackend });
  const generation = useCrewGeneration({ ...props, sessionId: session.sessionId, visibleSessionRef,
    generationKey: capabilities.generationKey, planRequest: capabilities.planRequest, layoutManagerRef,
    inputRef: composer.inputRef, setIsLoading: composer.setIsLoading, setMessages, saveMessageToBackend,
    setLastExecutionJobId: monitoring.setLastExecutionJobId, setExecutingJobId: monitoring.setExecutingJobId });
  const actions = useComposerActions({ props, composer, slash, variables, session, capabilities, messages, setMessages,
    executingJobId, markPendingExecution: monitoring.markPendingExecution, isUserNearBottomRef: scroll.isUserNearBottomRef,
    generation, setShowSessionList });
  return {
    props, composer, slash, session, capabilities, messages, setMessages, executingJobId,
    generationTraceId: generation.generationTraceId, scroll, actions, modelOptions, dark, colors: composerPalette(dark),
    showSessionList, setShowSessionList, chatPanelSide, setChatPanelSide, knowledgeUploadRef, knowledgeUploadWiring,
  };
}

const WorkflowChat: React.FC<WorkflowChatProps> = ({
  layout = 'panel',
  builderMode = 'crew',
  onFlowGenerated,
  onNodesGenerated,
  onLoadingStateChange,
  selectedModel = getDefaultModel(),
  selectedTools = [],
  isVisible = true,
  setSelectedModel,
  nodes = [],
  edges = [],
  onExecuteCrew,
  onToggleCollapse,
  chatSessionId: providedChatSessionId,
  onOpenLogs,
}) => {
  const chat = useWorkflowChat({
    layout, builderMode, onFlowGenerated, onNodesGenerated, onLoadingStateChange, selectedModel, selectedTools,
    isVisible, setSelectedModel, nodes, edges, onExecuteCrew, onToggleCollapse, providedChatSessionId, onOpenLogs,
  });
  if (layout === 'canvas') return <CanvasWorkflowChat chat={chat} />;
  return <PanelWorkflowChat chat={chat} />;
};

export default WorkflowChat;
export type { WorkflowChatProps } from './types';
