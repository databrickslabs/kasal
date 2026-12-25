import type { Node, Edge } from 'reactflow';
import type { StoreApi } from 'zustand';
import type { Tool } from '../../types/workflow/tool';
import type { ReasoningConfig } from '../../types/workflow/crew';
import type { TrifectaAssessment } from '../../utils/toolCapabilityManifest';

/** The two run kinds the store executes. */
export type ExecutionKind = 'crew' | 'flow';

export interface RunHistoryItem {
  id: string;
  jobId: string;
  status: string;
  createdAt: string;
  updatedAt: string;
  error?: string;
}

export interface CrewExecutionState {
  // Execution state
  isExecuting: boolean;
  /** A Run click (or the inputs dialog's confirm) is still starting its run. */
  isStartingRun: boolean;
  selectedModel: string;
  /**
   * Which agent runtime runs the next job: 'kasal' | 'crewai', or '' for the
   * configured default. Sits beside the model because it is the other thing you
   * choose when starting a run, and is sent with every execution payload.
   */
  reasoningEnabled: boolean;
  reasoningLLM: string;
  reasoningConfig: ReasoningConfig;
  schemaDetectionEnabled: boolean;
  processType: 'sequential' | 'hierarchical' | 'parallel';
  managerLLM: string;
  managerNodeId: string | null;  // ID of the manager node (if exists)
  isLoadingCrew: boolean;  // Flag to prevent manager removal during crew loading
  isCrewPlanningOpen: boolean;
  isScheduleDialogOpen: boolean;
  inputMode: 'dialog' | 'chat';
  tools: Tool[];
  selectedTools: Tool[];
  jobId: string | null;
  nodes: Node[];
  edges: Edge[];
  currentTaskId: string | null;
  completedTaskIds: string[];
  runHistory: RunHistoryItem[];
  userActive: boolean;
  inputVariables: Record<string, string>;
  showInputVariablesDialog: boolean;
  /**
   * The run the input dialog is collecting for. Carries its own nodes/edges
   * because the store's `nodes` holds whichever canvas was last synced, and
   * only the CREW canvas syncs — running a flow from `state.nodes` would send
   * agent/task nodes and fail with "requires at least one crew node".
   */
  pendingVariableExecution: { nodes: Node[]; edges: Edge[]; type: 'crew' | 'flow' } | null;

  // UI state
  errorMessage: string;
  showError: boolean;
  successMessage: string;
  showSuccess: boolean;

  // Trifecta warning dialog state
  showTrifectaDialog: boolean;
  trifectaAssessment: TrifectaAssessment | null;
  trifectaAcknowledged: boolean;
  pendingTrifectaExecution: { nodes: Node[]; edges: Edge[]; type: 'crew' | 'flow' } | null;

  // Setters
  setSelectedModel: (model: string) => void;
  setReasoningEnabled: (enabled: boolean) => void;
  setReasoningLLM: (model: string) => void;
  setReasoningConfig: (cfg: Partial<ReasoningConfig>) => void;
  setSchemaDetectionEnabled: (enabled: boolean) => void;
  setProcessType: (type: 'sequential' | 'hierarchical' | 'parallel') => void;
  setManagerLLM: (model: string) => void;
  setManagerNodeId: (id: string | null) => void;
  setIsLoadingCrew: (loading: boolean) => void;
  setCrewPlanningOpen: (open: boolean) => void;
  setScheduleDialogOpen: (open: boolean) => void;
  setSelectedTools: (tools: Tool[]) => void;
  setJobId: (id: string | null) => void;
  setErrorMessage: (message: string) => void;
  setShowError: (show: boolean) => void;
  setSuccessMessage: (message: string) => void;
  setShowSuccess: (show: boolean) => void;
  setNodes: (nodes: Node[]) => void;
  setEdges: (edges: Edge[]) => void;
  setIsExecuting: (isExecuting: boolean) => void;
  setTools: (tools: Tool[]) => void;
  setCurrentTaskId: (taskId: string | null) => void;
  setInputVariables: (variables: Record<string, string>) => void;
  setShowInputVariablesDialog: (show: boolean) => void;
  setInputMode: (mode: 'dialog' | 'chat') => void;
  setCompletedTaskIds: (taskIds: string[]) => void;
  setRunHistory: (history: RunHistoryItem[]) => void;
  setUserActive: (active: boolean) => void;
  cleanup: () => void;

  // Trifecta warning dialog methods
  setShowTrifectaDialog: (show: boolean) => void;
  handleTrifectaProceed: () => void;
  handleTrifectaCancel: () => void;

  // Execution methods
  executeCrew: (nodes: Node[], edges: Edge[]) => Promise<{ job_id: string } | null>;
  executeFlow: (nodes: Node[], edges: Edge[], savedFlowId?: string) => Promise<{ job_id: string } | null>;
  executeTab: (tabId: string, nodes: Node[], edges: Edge[], tabName?: string) => Promise<{ job_id: string } | null>;
  handleModelChange: (event: React.ChangeEvent<{ value: unknown }>) => void;
  handleRunClick: (type: 'crew' | 'flow') => Promise<void>;
  executeWithVariables: (variables: Record<string, string>) => Promise<void>;
}

/** Zustand `set` / `get` for the crew execution store, shared by the action modules. */
export type CrewSet = StoreApi<CrewExecutionState>['setState'];
export type CrewGet = StoreApi<CrewExecutionState>['getState'];
