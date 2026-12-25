import { Box } from '@mui/material';
import { BuilderAssistantHeader } from '../components/BuilderAssistantHeader';
import { BuilderAssistantStarters } from '../components/BuilderAssistantWelcome';
import { CanvasAssistantLayout } from '../components/CanvasAssistantLayout';
import { HtmlPreviewDialog } from '../components/HtmlPreviewDialog';
import { BuilderComposer } from './BuilderComposer';
import { BuilderConversation } from './BuilderConversation';
import { SessionHistoryPanel } from './SessionHistoryPanel';
import type { WorkflowChatModel } from './workflowChatModel';

interface ChatProps { chat: WorkflowChatModel }

/** The assistant docked over the canvas: the composer and responses live in the canvas layout. */
export function CanvasWorkflowChat({ chat }: ChatProps) {
  const { props, messages } = chat;
  return <>
    <CanvasAssistantLayout composer={<BuilderComposer chat={chat} />} response={<BuilderConversation chat={chat} />} sessionKey={`${props.builderMode}:${chat.session.sessionId}`}
      responseKey={messages[messages.length - 1]?.id} hasMessages={messages.length > 0 || !!chat.capabilities.hasCatalogCanvas} busy={chat.composer.isLoading || !!chat.executingJobId} dark={chat.dark}
      onHide={props.onToggleCollapse} />
    <HtmlPreviewDialog />
  </>;
}

/** The assistant as a side panel: header, history, conversation, composer and starters. */
export function PanelWorkflowChat({ chat }: ChatProps) {
  const { messages, showSessionList, dark, session, composer } = chat;
  const empty = messages.length === 0;
  return (
    <Box
      sx={{
        height: '100%',
        display: 'flex',
        flexDirection: 'column',
        position: 'relative',
        overflowX: 'hidden',
        overflowY: empty && !showSessionList ? 'auto' : 'hidden',
        backgroundColor: dark ? '#1B1F23' : '#FFFFFF',
        color: chat.colors.text,
        fontFamily: "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif",
        maxWidth: '100%',
        width: '100%',
      }}>
      {!showSessionList && (
        <BuilderAssistantHeader
          sessionName={session.currentSessionName}
          side={chat.chatPanelSide}
          dark={dark}
          onNewChat={chat.actions.handleNewConversation}
          onHistory={() => { chat.setShowSessionList(true); session.loadChatSessions(); }}
          onMove={() => chat.setChatPanelSide(chat.chatPanelSide === 'right' ? 'left' : 'right')}
          onCollapse={chat.props.onToggleCollapse}
        />
      )}

      {showSessionList && <SessionHistoryPanel chat={chat} />}
      <BuilderConversation chat={chat} />
      <BuilderComposer chat={chat} />
      {empty && !showSessionList && (
        <Box sx={{ flexShrink: 0, mb: 'auto' }}>
          <BuilderAssistantStarters
            dark={dark}
            disabled={composer.isLoading || !!chat.executingJobId}
            onPrompt={prompt => { chat.slash.handleInputChange(prompt); composer.inputRef.current?.focus(); }}
          />
        </Box>
      )}
      <HtmlPreviewDialog />
    </Box>
  );
}
