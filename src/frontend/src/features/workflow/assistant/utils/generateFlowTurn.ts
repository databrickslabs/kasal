import type { Dispatch, SetStateAction, MutableRefObject } from 'react';
import type { Node } from 'reactflow';
import { FlowService } from '../../../../api/workflow/FlowService';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { ChatMessage, FlowDraft } from '../types';

interface FlowTurnOptions {
  sessionId: string;
  inputValue: string;
  selectedModel: string;
  selectedMcpServers?: string[];
  selectedTools?: string[];
  nodes: Node[];
  flowRequest: MutableRefObject<AbortController | null>;
  setMessages: Dispatch<SetStateAction<ChatMessage[]>>;
  setInputValue: (value: string) => void;
  setIsLoading: (value: boolean) => void;
  saveMessageToBackend: (message: ChatMessage) => Promise<void>;
  onFlowGenerated?: (draft: FlowDraft) => void;
  beginGenerationTrace: (jobId: string) => void;
  setGenerationTraceId: (jobId: string | null) => void;
}

/** The assistant reply for a drafted flow: its name, the model's note, and any gaps. */
function flowDraftReply(draft: FlowDraft): ChatMessage {
  const hasNodes = draft.nodes.length > 0;
  const missing = draft.missing_capabilities?.length ? `\n\nNeeded: ${draft.missing_capabilities.join('; ')}` : '';
  return {
    id: `flow-response-${Date.now()}`, type: 'assistant', timestamp: new Date(),
    metadata: hasNodes ? { catalogKind: 'flow', catalogName: draft.name } : undefined,
    content: `${hasNodes ? `**${draft.name}**\n\n` : ''}${draft.message}${missing}${hasNodes ? '\n\nYour flow is on the canvas. Review the connections, then use Play to run it.' : ''}`,
  };
}

/** What to tell the user when generation failed: the server's detail, else the error. */
function flowErrorText(error: unknown): string {
  const detail = (error as { response?: { data?: { detail?: unknown } } }).response?.data?.detail;
  if (typeof detail === 'string') return detail;
  return error instanceof Error ? error.message : 'Could not build the flow. Please try again.';
}

export async function generateFlowTurn({ sessionId, inputValue, selectedModel, selectedMcpServers = [], selectedTools = [], nodes, flowRequest, setMessages, setInputValue, setIsLoading, saveMessageToBackend, onFlowGenerated, beginGenerationTrace, setGenerationTraceId }: FlowTurnOptions) {
  const controller = new AbortController();
  flowRequest.current = controller;
  const userMessage: ChatMessage = { id: `flow-user-${Date.now()}`, type: 'user', content: inputValue.trim(), timestamp: new Date() };
  const progressId = `flow-progress-${Date.now()}`;
  setMessages(prev => [...prev, userMessage, { id: progressId, type: 'assistant', content: 'Finding saved crews and connecting your flow…', isIntermediate: true, timestamp: new Date() }]);
  setInputValue(''); setIsLoading(true);
  useUILayoutStore.getState().setFlowPanelTab('responses');
  try {
    await saveMessageToBackend(userMessage);
    const draft = await FlowService.generateFlow({ prompt: userMessage.content, model: selectedModel, currentCrewIds: nodes.map(node => node.data?.crewId).filter(Boolean), signal: controller.signal, onStarted: beginGenerationTrace, sessionId, mcpServers: selectedMcpServers, tools: selectedTools });
    if (controller.signal.aborted) return;
    if (draft.nodes.length) onFlowGenerated?.(draft);
    const response = flowDraftReply(draft);
    setMessages(prev => [...prev.filter(message => message.id !== progressId), response]);
    await saveMessageToBackend(response);
  } catch (error) {
    if (!controller.signal.aborted) {
      const response: ChatMessage = { id: `flow-error-${Date.now()}`, type: 'assistant', timestamp: new Date(), content: flowErrorText(error) };
      setMessages(prev => [...prev.filter(message => message.id !== progressId), response]);
      await saveMessageToBackend(response);
    }
  } finally {
    setMessages(prev => prev.filter(message => message.id !== progressId));
    if (flowRequest.current === controller) { flowRequest.current = null; setIsLoading(false); setGenerationTraceId(null); }
  }
}
