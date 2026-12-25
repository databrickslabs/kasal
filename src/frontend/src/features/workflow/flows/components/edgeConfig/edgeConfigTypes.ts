import type { ConditionGroup } from '../../../../../utils/conditionGroups';
import type { FlowOutputContract } from '../FlowOutputSchema';

export type FlowLogicType = 'AND' | 'OR' | 'ROUTER' | 'NONE';

// State mapping: extract task output field and save to state variable
export interface StateMapping {
  sourceTaskId: string;   // Which task's output to read from
  outputField: string;    // Field to extract from task output (e.g., "confidence", "result.status")
  stateVariable: string;  // State variable name to save to (e.g., "confidence", "last_status")
}

export interface EdgeTask {
  id: string;
  name: string;
}

export interface AggregatedSourceTasks {
  crewName: string;
  tasks: EdgeTask[];
}

// HITL (Human in the Loop) configuration
export interface HITLConfig {
  enabled: boolean;
  message: string;                          // Message shown to approvers
  timeout_seconds: number;                  // Timeout before automatic action
  timeout_action: 'auto_reject' | 'fail';   // Action on timeout
  require_comment: boolean;                 // Require a comment to approve
}

export interface EdgeConfig {
  logicType: FlowLogicType;
  routerCondition?: string;       // Evaluated against state variables (e.g., "state.confidence > 0.8")
  isDefaultRoute?: boolean;       // The "otherwise" branch: taken when no other route matched
  outputContract?: FlowOutputContract | null;
  routerSchema?: string;          // Name of the output schema the router routes on (set on source crew's final task)
  description?: string;
  listenToTaskIds?: string[];     // Tasks from source crew to wait for
  targetTaskIds?: string[];       // Tasks from target crew to execute
  // State management (aligned with CrewAI Flow state)
  stateMappings?: StateMapping[]; // Extract task outputs → state variables (with sourceTaskId)
  checkpoint?: boolean;           // Enable @persist - checkpoint after this step for resume capability
  // Human approval enables any required flow persistence automatically.
  hitl?: HITLConfig;
}

/** Everything the connection dialog edits before it is saved as an EdgeConfig. */
export interface EdgeFormState {
  logicType: FlowLogicType;
  routerConditions: ConditionGroup[];
  isDefaultRoute: boolean;
  description: string;
  listenToTaskIds: string[];
  targetTaskIds: string[];
  routerSchema: string;
  outputContract: FlowOutputContract | null;
  saveError: string | null;
  hitl: HITLConfig;
}

export type UpdateEdgeForm = (patch: Partial<EdgeFormState>) => void;
