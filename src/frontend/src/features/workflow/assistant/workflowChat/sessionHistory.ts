import { ChatHistoryService, type ChatSession } from '../../../../api/chat/ChatHistoryService';
import { useUILayoutStore } from '../../../../store/uiLayout';
import type { ChatMessage, WorkflowChatProps } from '../types';
import { openConversationCanvas } from '../utils/conversationCanvas';
import type { SetChatMessages } from './builderMessages';

const JOB_NAMES_KEY = 'chatSessionJobNames';

const readSessionJobNames = (): Record<string, string> => JSON.parse(localStorage.getItem(JOB_NAMES_KEY) || '{}');

/** The session's run name when it has one, else the day it was last active. */
export function sessionLabel(session: ChatSession): string {
  const jobName = readSessionJobNames()[session.session_id];
  return jobName || `Session ${new Date(session.latest_timestamp).toLocaleDateString()}`;
}

export function sessionSummary(session: ChatSession): string {
  return `${new Date(session.latest_timestamp).toLocaleTimeString()} • ${session.message_count || 0} messages`;
}

/** Delete a session and its run name; a failure is reported in the conversation. */
export async function deleteChatSession(sessionId: string, loadChatSessions: () => void, setMessages: SetChatMessages) {
  try {
    await ChatHistoryService.deleteSession(sessionId);
    const sessionJobNames = readSessionJobNames();
    delete sessionJobNames[sessionId];
    localStorage.setItem(JOB_NAMES_KEY, JSON.stringify(sessionJobNames));
    loadChatSessions();
  } catch {
    const errorMessage: ChatMessage = {
      id: `error-${Date.now()}`,
      type: 'assistant',
      content: '❌ Failed to delete session. Please try again.',
      timestamp: new Date(),
    };
    setMessages(prev => [...prev, errorMessage]);
  }
}

interface ConversationNavigationOptions {
  layout: WorkflowChatProps['layout'];
  builderMode: WorkflowChatProps['builderMode'];
  startNewChat: () => void;
  loadSessionMessages: (sessionId: string) => Promise<void>;
  setShowSessionList: (open: boolean) => void;
}

/** Starting and reopening conversations: a canvas opens each in its own tab. */
export function conversationNavigation({ layout, builderMode, startNewChat, loadSessionMessages, setShowSessionList }: ConversationNavigationOptions) {
  const handleNewConversation = () => {
    if (layout === 'canvas') {
      openConversationCanvas(undefined, builderMode);
      if (builderMode === 'flow') useUILayoutStore.getState().setFlowPanelTab('crews');
    }
    else startNewChat();
    setShowSessionList(false);
  };
  const handleOpenConversation = (selectedSessionId: string) => {
    if (layout === 'canvas') {
      openConversationCanvas(selectedSessionId);
      setShowSessionList(false);
    } else { void loadSessionMessages(selectedSessionId); }
  };
  return { handleNewConversation, handleOpenConversation };
}
