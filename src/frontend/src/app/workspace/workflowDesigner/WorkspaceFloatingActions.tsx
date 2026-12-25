/**
 * The floating tutorial button and, on mobile, the quick-actions SpeedDial.
 */
import React from 'react';
import { Box, SpeedDial, SpeedDialAction, SpeedDialIcon } from '@mui/material';
import ChatIcon from '@mui/icons-material/Chat';
import HistoryIcon from '@mui/icons-material/History';
import SettingsIcon from '@mui/icons-material/Settings';
import TutorialButton from '../../../features/help/tutorial/TutorialButton';
import type { DialogManagerResult } from '../WorkflowDialogManager';

interface WorkspaceFloatingActionsProps {
  isMobile: boolean;
  setChatPanelVisible: (visible: boolean) => void;
  dialogManager: DialogManagerResult;
}

const WorkspaceFloatingActions: React.FC<WorkspaceFloatingActionsProps> = ({ isMobile, setChatPanelVisible, dialogManager }) => (
  <>
    <Box sx={{ position: 'absolute', right: 4, bottom: { xs: 84, sm: 12 }, zIndex: 1203 }}>
      <TutorialButton onClick={() => dialogManager.setIsTutorialOpen(true)} />
    </Box>

    {/* Mobile: SpeedDial for quick actions */}
    {isMobile && (
      <SpeedDial
        ariaLabel="Actions"
        sx={{ position: 'fixed', bottom: 16, right: 16, zIndex: 1100 }}
        icon={<SpeedDialIcon />}
      >
        <SpeedDialAction icon={<ChatIcon />} tooltipTitle="Chat" onClick={() => setChatPanelVisible(true)} />
        <SpeedDialAction icon={<HistoryIcon />} tooltipTitle="History" onClick={() => window.dispatchEvent(new Event('openWorkspaceActivity'))} />
        <SpeedDialAction icon={<SettingsIcon />} tooltipTitle="Settings" onClick={() => dialogManager.setIsConfigurationDialogOpen(true)} />
      </SpeedDial>
    )}
  </>
);

export default WorkspaceFloatingActions;
