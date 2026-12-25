import { Box, List, Typography } from '@mui/material';
import BuilderCatalogAction from '../components/BuilderCatalogAction';
import { BuilderAssistantWelcome } from '../components/BuilderAssistantWelcome';
import BuilderRunActivity from '../components/BuilderRunActivity';
import { ChatMessageItem } from '../components/ChatMessageItem';
import type { ChatMessage } from '../types';
import { builderTranscript } from '../utils/builderTranscript';
import type { WorkflowChatModel } from './workflowChatModel';

interface ChatProps { chat: WorkflowChatModel }

function conversationSx(empty: boolean, canvas: boolean, hidden: boolean) {
  return {
    flex: empty ? '0 0 auto' : 1,
    mt: empty ? 'auto' : 0,
    minHeight: 0,
    overflow: empty ? 'visible' : 'auto',
    px: empty ? 0 : canvas ? 2 : 2.5,
    py: empty || canvas ? 0 : 2,
    width: '100%',
    maxWidth: '100%',
    position: 'relative',
    ...(canvas && { '& .MuiListItem-root': { py: 0 }, '& .MuiListItemText-root': { my: 0 } }),
    minWidth: 0, // Prevent flex item from growing
    display: hidden ? 'none' : 'flex',
    flexDirection: 'column',
  } as const;
}

/** The name of the latest generated crew or flow, offered when saving to the catalog. */
function latestCatalogName(messages: ChatMessage[], builderMode: string): string | undefined {
  const catalogMessage = [...messages].reverse().find(message => message.metadata?.catalogKind === builderMode);
  const catalogName = catalogMessage?.metadata?.catalogName;
  return typeof catalogName === 'string' ? catalogName : undefined;
}

function EmptyConversation({ chat }: ChatProps) {
  if (chat.props.layout === 'canvas') {
    return <Box sx={{ p: 2.5 }}><Typography sx={{ fontSize: 13, color: 'text.secondary' }}>Ask Kasal to create or refine your workflow. Responses will appear here.</Typography></Box>;
  }
  return <BuilderAssistantWelcome dark={chat.dark} hasNodes={chat.props.nodes.length > 0} />;
}

function ConversationTranscript({ chat }: ChatProps) {
  const { executingJobId, generationTraceId, props } = chat;
  return (
    <List sx={{
      width: '100%',
      maxWidth: '100%',
      pt: 0, // Remove top padding
      pb: 0, // Remove bottom padding
    }}>
      {builderTranscript(chat.messages, executingJobId || generationTraceId).map(item => item.kind === 'activity'
        ? <BuilderRunActivity key={`activity-${item.jobId}`} jobId={item.jobId} running={item.jobId === executingJobId || item.jobId === generationTraceId} onOpenLogs={props.onOpenLogs} />
        : <ChatMessageItem key={item.message.id} message={item.message} onOpenLogs={props.onOpenLogs} appearance="assistant-panel" dark={chat.dark}
          sessionId={chat.session.sessionId} groupId={chat.capabilities.groupId || undefined} model={props.selectedModel} showCatalogAction={false} />)}
    </List>
  );
}

function CatalogActionRow({ chat }: ChatProps) {
  const { hasCatalogCanvas, generationCanvas } = chat.capabilities;
  const { builderMode } = chat.props;
  if (!hasCatalogCanvas || !generationCanvas) return null;
  return (
    <Box sx={{ px: 2, py: 1 }}>
      <BuilderCatalogAction key={`${generationCanvas.id}:${builderMode}`} canvasId={generationCanvas.id}
        suggestedName={latestCatalogName(chat.messages, builderMode)}
        flow={builderMode === 'flow'} disabled={chat.composer.isLoading || !!chat.executingJobId} />
    </Box>
  );
}

/** The scrolling conversation: the transcript (or a welcome) and the catalog action. */
export function BuilderConversation({ chat }: ChatProps) {
  const { scroll } = chat;
  const empty = chat.messages.length === 0 && !chat.executingJobId;
  return (
    <Box
      ref={scroll.messagesContainerRef}
      data-testid="builder-conversation-scroll"
      onScroll={scroll.handleMessagesScroll}
      onWheel={scroll.handleMessagesWheel}
      onKeyDown={scroll.handleMessagesKeyDown}
      sx={conversationSx(empty, chat.props.layout === 'canvas', chat.showSessionList)}>
      <Box ref={scroll.messagesContentRef} sx={{ flexShrink: 0 }}>
        {empty ? <EmptyConversation chat={chat} /> : <ConversationTranscript chat={chat} />}
        <CatalogActionRow chat={chat} />
      </Box>
    </Box>
  );
}
