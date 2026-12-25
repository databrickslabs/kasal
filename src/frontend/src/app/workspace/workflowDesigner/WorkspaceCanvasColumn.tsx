/**
 * The canvas column: the crew/flow canvases with their toolbar, panel
 * controls, preview host and chat, inset from the sidebars and the
 * conversation pane.
 */
import React from 'react';
import { Box } from '@mui/material';
import BuilderPanelControls from '../../sessions/BuilderPanelControls';
import DesignerPanels, { type DesignerPanelsProps } from './DesignerPanels';
import CanvasControls from './CanvasControls';
import CanvasChatOverlay, { type CanvasChatState } from './CanvasChatOverlay';

interface WorkspaceCanvasColumnProps extends DesignerPanelsProps {
  chat: CanvasChatState;
}

const WorkspaceCanvasColumn: React.FC<WorkspaceCanvasColumnProps> = ({ chat, ...panels }) => {
  const { layout, crew, flow, view, execution } = panels;
  return (
    <Box sx={{
      flex: 1,
      display: 'flex',
      flexDirection: 'row',
      overflow: 'hidden',
      position: 'relative',
      marginRight: `${layout.contentMarginRight}px`,
      marginTop: layout.responseFocused && layout.isCompact ? '55vh' : 0,
      marginLeft: `${layout.effectiveLeftMargin}px` // Push entire content area to the right of LeftSidebar
    }}>
      {/* Main content area with WorkflowPanels */}
      <Box sx={{
        flex: 1,
        display: 'flex',
        flexDirection: 'column',
        overflow: 'hidden',
        position: 'relative'
      }}>
        <DesignerPanels {...panels} />

        {!layout.showRunHistory && <Box sx={{ position: 'absolute', top: 4, right: 8, zIndex: 25 }}><BuilderPanelControls /></Box>}
        <CanvasControls areFlowsVisible={layout.areFlowsVisible} crew={crew} flow={flow} view={view} execution={execution} />

        {/* The shared Chat preview occupies the canvas column, so it follows
            the conversation when the user swaps left and right. */}
        <Box id="builder-assistant-preview-host" sx={{ position: 'absolute', inset: 0, zIndex: 20, pointerEvents: 'none' }} />

        <CanvasChatOverlay layout={layout} crew={crew} flow={flow} instances={view.instances} execution={execution} chat={chat} />
      </Box>
    </Box>
  );
};

export default WorkspaceCanvasColumn;
