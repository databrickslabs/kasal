import React from 'react';
import { useJobManagementStore } from '../../../../../store/jobManagement';
import { Tool as ToolType } from '../../../../../types/workflow/agent';
import AgentGenerationDialog from '../../../agents/components/AgentGenerationDialog';
import TaskGenerationDialog from '../../../tasks/components/TaskGenerationDialog';
import CrewFlowSelectionDialog from '../../../crews/components/CrewFlowDialog/CrewFlowDialog';
import LLMSelectionDialog from '../../../agents/components/LLMSelectionDialog';
import MaxRPMSelectionDialog from '../../../agents/components/MaxRPMSelectionDialog';
import ToolSelectionDialog from '../../../agents/components/ToolSelectionDialog';
import MCPConfigDialog from '../../../../configuration/mcp/components/MCPConfigDialog';
import type { CrewCanvasDialogState, SetDialogOpen } from './hooks/useCrewCanvasDialogState';
import type { CrewCanvasActions } from './hooks/useCrewCanvasActions';

interface CrewCanvasDialogsProps {
  dialogs: CrewCanvasDialogState;
  setDialogOpen: SetDialogOpen;
  actions: CrewCanvasActions;
  tools: ToolType[];
}

/** Every dialog the crew canvas opens, from shortcuts or window events. */
const CrewCanvasDialogs: React.FC<CrewCanvasDialogsProps> = ({ dialogs, setDialogOpen, actions, tools }) => {
  // Atomic selectors: a whole-store subscription re-rendered the canvas on
  // every unrelated job-management/crew-execution update.
  const selectedTools = useJobManagementStore(state => state.selectedTools);
  const setSelectedTools = useJobManagementStore(state => state.setSelectedTools);

  return (
    <>
      <AgentGenerationDialog
        open={dialogs.agentGeneration}
        onClose={() => setDialogOpen('agentGeneration', false)}
        onAgentGenerated={actions.handleAgentGenerated}
        tools={tools}
        selectedTools={selectedTools}
        onToolsChange={setSelectedTools}
      />
      <TaskGenerationDialog
        open={dialogs.taskGeneration}
        onClose={() => setDialogOpen('taskGeneration', false)}
        onTaskGenerated={actions.handleTaskGenerated}
      />
      <CrewFlowSelectionDialog
        embedded
        open={dialogs.crewFlow}
        onClose={() => setDialogOpen('crewFlow', false)}
        onCrewSelect={actions.handleCrewSelect}
        onFlowSelect={actions.handleFlowSelect}
      />
      <LLMSelectionDialog
        open={dialogs.llm}
        onClose={() => setDialogOpen('llm', false)}
        onSelectLLM={actions.handleUpdateAllAgentsLLM}
      />
      <MaxRPMSelectionDialog
        open={dialogs.maxRpm}
        onClose={() => setDialogOpen('maxRpm', false)}
        onSelectMaxRPM={actions.handleMaxRPMSelected}
      />
      <ToolSelectionDialog
        open={dialogs.tools}
        onClose={() => setDialogOpen('tools', false)}
        onSelectTools={actions.handleChangeToolsForAllAgents}
      />
      <MCPConfigDialog open={dialogs.mcp} onClose={() => setDialogOpen('mcp', false)} />
    </>
  );
};

export default CrewCanvasDialogs;
