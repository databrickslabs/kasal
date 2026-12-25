import { create } from 'zustand';
import type { CrewExecutionState } from './crewExecution/types';
import { createInitialCrewState, createCleanupAction } from './crewExecution/initialState';
import { createCrewSetters } from './crewExecution/setterActions';
import { createTrifectaActions } from './crewExecution/trifectaActions';
import { createExecuteCrew } from './crewExecution/executeCrew';
import { createExecuteFlow } from './crewExecution/executeFlow';
import { createExecuteTab } from './crewExecution/executeTab';
import { createHandleRunClick } from './crewExecution/handleRunClick';
import { createExecuteWithVariables } from './crewExecution/executeWithVariables';

// Reasoning controls (the model's native thinking budget). Defined in types/workflow/crew
// (a leaf module) and re-exported here so existing imports keep working without an
// import cycle (builderCanvasStore <-> crewExecution). Sent to the backend as
// `reasoning_config` only when reasoning is enabled.
export type { ReasoningConfig } from '../types/workflow/crew';
export { DEFAULT_REASONING_CONFIG } from './crewExecution/initialState';
export { mergeToolConfigs, hiddenMcpServers } from './crewExecution/toolConfigSync';

export const useCrewExecutionStore = create<CrewExecutionState>((set, get) => ({
  ...createInitialCrewState(),
  ...createCrewSetters(set, get),
  ...createCleanupAction(set),
  ...createTrifectaActions(set, get),
  executeCrew: createExecuteCrew(set, get),
  executeFlow: createExecuteFlow(set, get),
  executeTab: createExecuteTab(set, get),
  handleRunClick: createHandleRunClick(set, get),
  executeWithVariables: createExecuteWithVariables(set, get),
}));

// Expose store on window for debugging
if (typeof window !== 'undefined') {
  (window as unknown as Record<string, unknown>).useCrewExecutionStore = useCrewExecutionStore;
}
