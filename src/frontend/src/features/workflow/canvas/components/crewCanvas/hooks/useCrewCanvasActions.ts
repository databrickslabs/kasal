import React, { useCallback } from 'react';
import { EdgeChange, Node, NodeChange, ReactFlowInstance } from 'reactflow';
import { useAgentHandlers } from '../../../../../../hooks/workflow/useAgentHandlers';
import { useTaskHandlers } from '../../../../../../hooks/workflow/useTaskHandlers';
import { useCrewFlowHandlers } from '../../../../../../hooks/workflow/useCrewFlowHandlers';
import { useToolHandlers } from '../../../../../../hooks/workflow/useToolHandlers';
import type { SuccessNotice } from './useSuccessNotice';

export interface CrewCanvasActionsOptions {
  nodes: Node[];
  onNodesChange: (changes: NodeChange[]) => void;
  onEdgesChange: (changes: EdgeChange[]) => void;
  reactFlowInstanceRef: React.MutableRefObject<ReactFlowInstance | null>;
  notice: SuccessNotice;
}

/** What the crew canvas dialogs do once the user confirms them. */
export const useCrewCanvasActions = ({
  nodes,
  onNodesChange,
  onEdgesChange,
  reactFlowInstanceRef,
  notice,
}: CrewCanvasActionsOptions) => {
  const { setSuccessMessage, setShowSuccess } = notice;
  const feedback = { setSuccessMessage, setShowSuccess };

  const {
    handleAgentGenerated,
    handleUpdateAllAgentsLLM,
    handleUpdateAllAgentsMaxRPM,
  } = useAgentHandlers({ nodes, onNodesChange, reactFlowInstanceRef, ...feedback });
  const { handleTaskGenerated } = useTaskHandlers({ nodes, onNodesChange, reactFlowInstanceRef, ...feedback });
  const { handleCrewSelect, handleFlowSelect } = useCrewFlowHandlers({ onNodesChange, onEdgesChange, ...feedback });
  const { handleChangeToolsForAllAgents } = useToolHandlers({ reactFlowInstanceRef, ...feedback });

  const handleMaxRPMSelected = useCallback(async (maxRPM: string) => {
    const numericMaxRPM = parseInt(maxRPM, 10);
    if (!isNaN(numericMaxRPM)) {
      await handleUpdateAllAgentsMaxRPM(numericMaxRPM);
    }
  }, [handleUpdateAllAgentsMaxRPM]);

  return {
    handleAgentGenerated,
    handleTaskGenerated,
    handleCrewSelect,
    handleFlowSelect,
    handleUpdateAllAgentsLLM,
    handleMaxRPMSelected,
    handleChangeToolsForAllAgents,
  };
};

export type CrewCanvasActions = ReturnType<typeof useCrewCanvasActions>;
