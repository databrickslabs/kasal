/**
 * What WorkflowDesigner reads from the crew execution store.
 */
import { useShallow } from 'zustand/react/shallow';
import { useCrewExecutionStore } from '../../../../store/crewExecution';

export const useCrewExecutionControls = () => useCrewExecutionStore(useShallow(state => ({
  isExecuting: state.isExecuting,
  selectedModel: state.selectedModel,
  reasoningEnabled: state.reasoningEnabled,
  setSelectedModel: state.setSelectedModel,
  setReasoningEnabled: state.setReasoningEnabled,
  handleRunClick: state.handleRunClick,
  executeFlow: state.executeFlow,
  setCrewExecutionNodes: state.setNodes,
  setCrewExecutionEdges: state.setEdges,
  showInputVariablesDialog: state.showInputVariablesDialog,
  setShowInputVariablesDialog: state.setShowInputVariablesDialog,
  executeWithVariables: state.executeWithVariables,
  pendingVariableExecution: state.pendingVariableExecution,
  // Trifecta warning dialog state
  showTrifectaDialog: state.showTrifectaDialog,
  trifectaAssessment: state.trifectaAssessment,
  handleTrifectaProceed: state.handleTrifectaProceed,
  handleTrifectaCancel: state.handleTrifectaCancel,
})));

export type CrewExecutionControls = ReturnType<typeof useCrewExecutionControls>;
