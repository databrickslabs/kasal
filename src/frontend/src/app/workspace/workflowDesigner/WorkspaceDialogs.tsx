/**
 * The designer's dialogs, snackbar and menus, in the order they mount.
 */
import React, { useRef } from 'react';
import type { Edge, Node } from 'reactflow';
import { Alert, Button, Dialog, DialogContent, Menu, Snackbar } from '@mui/material';
import ScheduleDialog from '../../../features/workflow/scheduling/components/ScheduleDialog';
import APIKeys from '../../../features/configuration/components/APIKeys/APIKeys';
import Configuration from '../../../features/configuration/components/Configuration';
import { InputVariablesDialog } from '../../../features/executions/components/InputVariablesDialog';
import ShowLogs from '../../../features/executions/components/ShowLogs';
import SaveCrew from '../../../features/workflow/crews/components/SaveCrew';
import SaveFlow from '../../../features/workflow/flows/components/SaveFlow';
import TrifectaWarningDialog from '../../../features/workflow/crews/components/TrifectaWarningDialog';
import type { useErrorManager } from '../../../hooks/workflow/useErrorManager';
import type { DialogManagerResult } from '../WorkflowDialogManager';
import type { useContextMenuHandlers } from '../WorkflowEventHandlers';
import type { CrewCanvasState } from './workflowDesignerTypes';
import type { CrewExecutionControls } from './hooks/useCrewExecutionControls';
import type { ExecutionLogsDialog } from './hooks/useExecutionLogs';

interface SettingsDialogsProps {
  dialogManager: DialogManagerResult;
  nodes: Node[];
  edges: Edge[];
  selectedModel: string;
}

const SettingsDialogs: React.FC<SettingsDialogsProps> = ({ dialogManager, nodes, edges, selectedModel }) => (
  <>
    <ScheduleDialog
      open={dialogManager.isScheduleDialogOpen}
      onClose={() => dialogManager.setScheduleDialogOpen(false)}
      nodes={nodes}
      edges={edges}
      selectedModel={selectedModel}
    />

    <Dialog
      open={dialogManager.isAPIKeysDialogOpen}
      onClose={() => dialogManager.setIsAPIKeysDialogOpen(false)}
      maxWidth="lg"
      fullWidth
    >
      <DialogContent>
        <APIKeys />
      </DialogContent>
    </Dialog>

    <Dialog
      open={dialogManager.isConfigurationDialogOpen}
      onClose={() => dialogManager.setIsConfigurationDialogOpen(false)}
      fullScreen
      aria-label="Settings"
      PaperProps={{
        sx: {
          border: 0,
          borderRadius: 0,
          boxShadow: 'none'
        }
      }}
    >
      <DialogContent sx={{ p: 0, overflow: 'hidden', display: 'flex', flexDirection: 'column' }}>
        <Configuration onClose={() => dialogManager.setIsConfigurationDialogOpen(false)} />
      </DialogContent>
    </Dialog>
  </>
);

interface RunFeedbackProps {
  nodes: Node[];
  execution: CrewExecutionControls;
  errors: ReturnType<typeof useErrorManager>;
  contextMenu: ReturnType<typeof useContextMenuHandlers>;
}

const RunFeedback: React.FC<RunFeedbackProps> = ({ nodes, execution, errors, contextMenu }) => {
  const { paneContextMenu } = contextMenu;
  return (
    <>
      {/* Input Variables Dialog */}
      <InputVariablesDialog
        open={execution.showInputVariablesDialog}
        onClose={() => execution.setShowInputVariablesDialog(false)}
        onConfirm={execution.executeWithVariables}
        /* The pending run's own nodes: `nodes` here is the CREW canvas, so a
           flow run would otherwise be offered the wrong canvas's variables. */
        nodes={execution.pendingVariableExecution?.nodes ?? nodes}
      />

      {/* Error handling */}
      <Snackbar
        open={errors.showError}
        autoHideDuration={6000}
        onClose={errors.handleCloseError}
        anchorOrigin={{ vertical: 'top', horizontal: 'center' }}
      >
        <Alert
          onClose={errors.handleCloseError}
          severity="error"
          variant="filled"
          sx={{ whiteSpace: 'pre-line' }}
        >
          {errors.errorMessage}
        </Alert>
      </Snackbar>

      {/* Context menu for the pane */}
      <Menu
        open={paneContextMenu !== null}
        onClose={contextMenu.handlePaneContextMenuClose}
        anchorReference="anchorPosition"
        anchorPosition={
          paneContextMenu !== null
            ? { top: paneContextMenu.mouseY, left: paneContextMenu.mouseX }
            : undefined
        }
      >
        {/* Add your menu items here if needed */}
      </Menu>
    </>
  );
};

interface SaveAndLogDialogsProps {
  crew: CrewCanvasState;
  flowNodes: Node[];
  flowEdges: Edge[];
  execution: CrewExecutionControls;
  logsDialog: ExecutionLogsDialog;
}

const SaveAndLogDialogs: React.FC<SaveAndLogDialogsProps> = ({ crew, flowNodes, flowEdges, execution, logsDialog }) => {
  // Refs for the Save dialogs' hidden triggers
  const saveCrewRef = useRef<HTMLButtonElement>(null);
  const saveFlowRef = useRef<HTMLButtonElement>(null);
  return (
    <>
      {crew.nodes.length > 0 && (
        <SaveCrew
          nodes={crew.nodes}
          edges={crew.edges}
          trigger={<Button style={{ display: 'none' }} ref={saveCrewRef}>Save</Button>}
        />
      )}

      {/* CRITICAL: Use flowNodes/flowEdges for Flow canvas, NOT crew canvas nodes */}
      {flowNodes.length > 0 && (
        <SaveFlow
          nodes={flowNodes}
          edges={flowEdges}
          trigger={<Button style={{ display: 'none' }} ref={saveFlowRef}>Save Flow</Button>}
        />
      )}

      {/* Execution Logs Dialog */}
      <ShowLogs {...logsDialog} />

      {/* Trifecta Security Warning Dialog */}
      <TrifectaWarningDialog
        open={execution.showTrifectaDialog}
        assessment={execution.trifectaAssessment}
        onProceed={execution.handleTrifectaProceed}
        onCancel={execution.handleTrifectaCancel}
      />
    </>
  );
};

interface WorkspaceDialogsProps {
  dialogManager: DialogManagerResult;
  crew: CrewCanvasState;
  flowNodes: Node[];
  flowEdges: Edge[];
  execution: CrewExecutionControls;
  errors: ReturnType<typeof useErrorManager>;
  contextMenu: ReturnType<typeof useContextMenuHandlers>;
  logsDialog: ExecutionLogsDialog;
}

const WorkspaceDialogs: React.FC<WorkspaceDialogsProps> = ({
  dialogManager, crew, flowNodes, flowEdges, execution, errors, contextMenu, logsDialog,
}) => (
  <>
    <SettingsDialogs dialogManager={dialogManager} nodes={crew.nodes} edges={crew.edges} selectedModel={execution.selectedModel} />
    {/* Flow creation is now handled via the FlowCanvas palette */}
    <RunFeedback nodes={crew.nodes} execution={execution} errors={errors} contextMenu={contextMenu} />
    <SaveAndLogDialogs crew={crew} flowNodes={flowNodes} flowEdges={flowEdges} execution={execution} logsDialog={logsDialog} />
  </>
);

export default WorkspaceDialogs;
