import type { CrewExecutionState, CrewGet, CrewSet } from './types';

/** The plain setters, plus the model change handler. */
export const createCrewSetters = (
  set: CrewSet,
  get: CrewGet,
): Pick<
  CrewExecutionState,
  | 'setSelectedModel' | 'setReasoningEnabled' | 'setReasoningLLM' | 'setReasoningConfig'
  | 'setSchemaDetectionEnabled' | 'setProcessType' | 'setManagerLLM' | 'setManagerNodeId'
  | 'setIsLoadingCrew' | 'setCrewPlanningOpen' | 'setScheduleDialogOpen' | 'setSelectedTools'
  | 'setJobId' | 'setErrorMessage' | 'setShowError' | 'setSuccessMessage' | 'setShowSuccess'
  | 'setNodes' | 'setEdges' | 'setIsExecuting' | 'setTools' | 'setCurrentTaskId'
  | 'setInputVariables' | 'setShowInputVariablesDialog' | 'setInputMode' | 'setCompletedTaskIds'
  | 'setRunHistory' | 'setUserActive' | 'handleModelChange'
> => ({
  setSelectedModel: (model) => set({ selectedModel: model as string }),
  setReasoningEnabled: (enabled) => set({ reasoningEnabled: enabled }),
  setReasoningLLM: (model) => set({ reasoningLLM: model }),
  setReasoningConfig: (cfg) => set((state) => ({ reasoningConfig: { ...state.reasoningConfig, ...cfg } })),
  setSchemaDetectionEnabled: (enabled) => set({ schemaDetectionEnabled: enabled }),
  setProcessType: (type) => {
    console.log('[CrewExecutionStore] Setting process type to:', type);
    localStorage.setItem('crewai-process-type', type);
    set({ processType: type });
    console.log('[CrewExecutionStore] Process type set, new state:', get().processType);
  },
  setManagerLLM: (model) => {
    localStorage.setItem('crewai-manager-llm', model);
    set({ managerLLM: model });
  },
  setManagerNodeId: (id) => set({ managerNodeId: id }),
  setIsLoadingCrew: (loading) => set({ isLoadingCrew: loading }),
  setCrewPlanningOpen: (open) => set({ isCrewPlanningOpen: open }),
  setScheduleDialogOpen: (open) => set({ isScheduleDialogOpen: open }),
  setSelectedTools: (tools) => set({ selectedTools: tools }),
  setJobId: (id) => set({ jobId: id }),
  setErrorMessage: (message) => set({ errorMessage: message }),
  setShowError: (show) => set({ showError: show }),
  setSuccessMessage: (message) => set({ successMessage: message }),
  setShowSuccess: (show) => set({ showSuccess: show }),
  setNodes: (nodes) => {
    set({ nodes });
  },
  setEdges: (edges) => {
    set({ edges });
  },
  setIsExecuting: (isExecuting) => set({ isExecuting }),
  setTools: (tools) => set({ tools }),
  setCurrentTaskId: (taskId) => set({ currentTaskId: taskId }),
  setInputVariables: (variables) => set({ inputVariables: variables }),
  setShowInputVariablesDialog: (show) => set({ showInputVariablesDialog: show }),
  setInputMode: (mode) => {
    localStorage.setItem('crewai-input-mode', mode);
    set({ inputMode: mode });
  },
  setCompletedTaskIds: (taskIds) => set({ completedTaskIds: taskIds }),
  setRunHistory: (history) => set({ runHistory: history }),
  setUserActive: (active) => set({ userActive: active }),
  handleModelChange: (event) => {
    set({ selectedModel: event.target.value as string });
  },
});
