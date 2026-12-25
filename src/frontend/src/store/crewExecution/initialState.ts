import { getDefaultModel } from '../../config/defaultModel';
import type { ReasoningConfig } from '../../types/workflow/crew';
import type { CrewExecutionState, CrewSet } from './types';

// Low by default: the smallest thinking budget is the fastest and cheapest, and
// models without a native reasoning budget ignore the setting entirely. Users can
// raise it per crew.
export const DEFAULT_REASONING_CONFIG: ReasoningConfig = {
  reasoning_effort: 'low',
};

/** Initial values of every data field. Reads localStorage, so call it when the store is created. */
export const createInitialCrewState = () => ({
  // Initial state
  isExecuting: false,
  isStartingRun: false,
  selectedModel: getDefaultModel(),
  // Empty means "whatever Configuration -> Engines says". Persisted like the
  // process type so a choice survives a reload.
  reasoningEnabled: false,
  reasoningLLM: '',
  reasoningConfig: { ...DEFAULT_REASONING_CONFIG },
  schemaDetectionEnabled: true,
  processType: (localStorage.getItem('crewai-process-type') as 'sequential' | 'hierarchical' | 'parallel') || 'sequential',
  managerLLM: localStorage.getItem('crewai-manager-llm') || '',
  managerNodeId: null,
  isLoadingCrew: false,
  isCrewPlanningOpen: false,
  isScheduleDialogOpen: false,
  inputMode: (localStorage.getItem('crewai-input-mode') as 'dialog' | 'chat') || 'dialog',
  tools: [],
  selectedTools: [],
  jobId: null,
  nodes: [],
  edges: [],
  currentTaskId: null,
  completedTaskIds: [],
  runHistory: [],
  userActive: false,
  inputVariables: {},
  showInputVariablesDialog: false,
  pendingVariableExecution: null,
  errorMessage: '',
  showError: false,
  successMessage: '',
  showSuccess: false,

  // Trifecta warning dialog state
  showTrifectaDialog: false,
  trifectaAssessment: null,
  trifectaAcknowledged: false,
  pendingTrifectaExecution: null,
});

/** Clears the run's execution and error state. */
export const createCleanupAction = (set: CrewSet): Pick<CrewExecutionState, 'cleanup'> => ({
  cleanup: () => set({
    isExecuting: false,
    jobId: null,
    currentTaskId: null,
    completedTaskIds: [],
    runHistory: [],
    userActive: false,
    errorMessage: '',
    showError: false,
    successMessage: '',
    showSuccess: false
  }),
});
