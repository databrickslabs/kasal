import { Box, CircularProgress, IconButton, List, ListItemButton, ListItemText, Stack, Tooltip, Typography } from '@mui/material';
import CloseIcon from '@mui/icons-material/Close';
import DeleteIcon from '@mui/icons-material/Delete';
import RefreshIcon from '@mui/icons-material/Refresh';
import { deleteChatSession, sessionLabel, sessionSummary } from './sessionHistory';
import type { WorkflowChatModel } from './workflowChatModel';

interface ChatProps { chat: WorkflowChatModel }

const headerSx = {
  p: 2.5,
  borderBottom: 0,
  borderColor: 'divider',
  backgroundColor: 'transparent',
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between'
};

function HistoryHeader({ chat, onClose }: ChatProps & { onClose: () => void }) {
  const { isLoadingSessions, loadChatSessions } = chat.session;
  return (
    <Box sx={headerSx}>
      <Typography variant="subtitle2" sx={{ fontWeight: 600 }}>Chat History</Typography>
      <Stack direction="row" spacing={0.5}>
        <Tooltip title="Refresh">
          <IconButton
            size="small"
            onClick={loadChatSessions}
            disabled={isLoadingSessions}
          >
            {isLoadingSessions ? <CircularProgress size={20} /> : <RefreshIcon />}
          </IconButton>
        </Tooltip>
        <Tooltip title="Close">
          <IconButton
            size="small"
            autoFocus
            onClick={onClose}
          >
            <CloseIcon fontSize="small" />
          </IconButton>
        </Tooltip>
      </Stack>
    </Box>
  );
}

function SessionList({ chat }: ChatProps) {
  const { session, props, actions } = chat;
  const openDisabled = props.layout === 'canvas' && (chat.composer.isLoading || !!chat.executingJobId);
  return (
    <List sx={{ p: 0 }}>
      {session.chatSessions.map((item) => (
        <ListItemButton
          key={item.session_id}
          onClick={() => actions.handleOpenConversation(item.session_id)}
          disabled={openDisabled}
          selected={item.session_id === session.sessionId}
          sx={{
            borderRadius: '12px',
            mb: 0.5,
            border: 0,
            '&.Mui-selected': { backgroundColor: chat.colors.hover },
          }}
        >
          <ListItemText primary={sessionLabel(item)} secondary={sessionSummary(item)} />
          <Tooltip title="Delete Session">
            <IconButton
              edge="end"
              size="small"
              onClick={async (e) => {
                e.stopPropagation();
                await deleteChatSession(item.session_id, session.loadChatSessions, chat.setMessages);
              }}
            >
              <DeleteIcon fontSize="small" />
            </IconButton>
          </Tooltip>
        </ListItemButton>
      ))}
    </List>
  );
}

/** The panel's list of past conversations; Escape or Close returns to the composer. */
export function SessionHistoryPanel({ chat }: ChatProps) {
  const close = () => {
    chat.setShowSessionList(false);
    requestAnimationFrame(() => chat.composer.inputRef.current?.focus());
  };
  return (
    <Box
      role="region"
      aria-label="Conversation history"
      onKeyDown={e => { if (e.key === 'Escape') close(); }}
      sx={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}
    >
      <HistoryHeader chat={chat} onClose={close} />
      <Box sx={{ flex: 1, overflow: 'auto', p: 2 }}>
        {chat.session.chatSessions.length === 0 ? (
          <Typography variant="body2" color="text.secondary" sx={{ textAlign: 'center', mt: 4 }}>
            No previous chat sessions found
          </Typography>
        ) : (
          <SessionList chat={chat} />
        )}
      </Box>
    </Box>
  );
}
