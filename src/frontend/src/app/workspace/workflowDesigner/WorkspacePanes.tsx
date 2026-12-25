/**
 * The panes beside the canvas column: the Chat workspace (Chat mode), and
 * the resizable conversation pane that responses and execution history share.
 */
import React from 'react';
import { Box, Drawer } from '@mui/material';
import ChatWorkspace from '../../../features/chat/ChatWorkspace';
import BuilderPanelControls from '../../sessions/BuilderPanelControls';
import WorkspaceSplitDivider from '../WorkspaceSplitDivider';
import type { WorkspaceLayout } from './hooks/useWorkspaceLayout';

interface ChatWorkspaceHostProps {
  isChatMode: boolean;
  sessionSidebarWidth: number;
  onOpenSettings: () => void;
}

/**
 * Chat workspace — replaces the crew/flow canvas and all of its
 * sidebars/panels when the user switches to Chat mode. Kept mounted
 * (hidden) once opened so a running crew's live SSE stream and state
 * survive switching to other modes and back.
 */
export const ChatWorkspaceHost: React.FC<ChatWorkspaceHostProps> = ({ isChatMode, sessionSidebarWidth, onOpenSettings }) => (
  <Box
    sx={{
      display: isChatMode ? 'flex' : 'none',
      marginLeft: `${sessionSidebarWidth}px`,
      flex: isChatMode ? 1 : '0 0 auto',
      overflow: 'hidden',
      position: 'relative',
    }}
  >
    <ChatWorkspace onOpenSettings={onOpenSettings} />
  </Box>
);

// The pane's inset from the window edge on one side.
const paneInset = (isCompact: boolean, onThisSide: boolean, sidebarWidth: number): number | 'auto' => {
  if (isCompact) return 56;
  return onThisSide ? sidebarWidth + 8 : 'auto';
};

const conversationPaperSx = (layout: WorkspaceLayout) => {
  const { isCompact, assistantPanelSide } = layout;
  return {
    background: 'transparent',
    left: paneInset(isCompact, assistantPanelSide === 'left', layout.sessionSidebarWidth),
    right: paneInset(isCompact, assistantPanelSide === 'right', layout.rightSidebarWidth),
    top: 0,
    bottom: 8,
    height: 'auto',
    width: isCompact ? 'calc(100vw - 112px)' : layout.responseMainWidth - 16,
    ...(isCompact ? { bottom: 'auto', height: 'calc(55vh - 16px)' } : {}),
    border: 0,
    borderRadius: '20px',
    overflow: 'hidden',
    boxShadow: 'none',
  };
};

/** Responses and execution history share a resizable workspace pane. */
export const ConversationPane: React.FC<{ layout: WorkspaceLayout }> = ({ layout }) => {
  const { assistantPanelSide, isCompact } = layout;
  return (
    <>
      {!isCompact && (
        <WorkspaceSplitDivider side={assistantPanelSide} ratio={layout.assistantPanelRatio} leftInset={layout.sessionSidebarWidth} rightInset={layout.rightSidebarWidth} onChange={layout.setAssistantPanelRatio} />
      )}
      <Drawer anchor={assistantPanelSide} variant={isCompact && !layout.responseFocused ? 'temporary' : 'persistent'} open onClose={() => layout.setExecutionHistoryVisible(false)}
        PaperProps={{ 'data-testid': 'workspace-conversation-pane', sx: conversationPaperSx(layout) }}>
        <BuilderPanelControls />
        {layout.areFlowsVisible && <Box id="builder-available-crews-host" sx={{ flex: 1, minHeight: 0, display: layout.showingCrews ? 'flex' : 'none', flexDirection: 'column' }} />}
        <Box id="builder-assistant-response-host" sx={{ flex: 1, minHeight: 0, display: layout.showingResponses ? 'flex' : 'none', flexDirection: 'column' }} />
        <Box id="builder-assistant-composer-host" sx={{ flexShrink: 0 }} />
      </Drawer>
    </>
  );
};
