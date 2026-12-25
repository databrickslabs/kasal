/** Wire shapes the REST trace poller reads. */
import type { RunResult } from '../../../types/execution/run';
import type { TaskStatus } from '../../../types/execution/task';
import type { Trace } from '../../../types/execution/trace';

/** The /executions/{id} row: lean (no result) on every tick, full once at the end. */
export interface ExecutionStatusRow {
  status?: string;
  execution_type?: string;
  run_name?: string;
  error?: string;
  result?: RunResult;
  created_at?: string;
  updated_at?: string;
  completed_at?: string;
  group_id?: string;
}

/** GET /traces/job/{id}?since_id=N — only the rows newer than the cursor. */
export interface TracePage {
  traces?: Trace[];
}

/** One crew's state from GET /traces/job/{id}/crew-node-states. */
export interface ServerCrewNodeState {
  status: 'pending' | 'running' | 'completed' | 'failed' | 'warning';
  started_at?: string;
  completed_at?: string;
  failed_at?: string;
  task_count?: number;
  completed_count?: number;
}

/** One task's state from GET /traces/job/{id}/task-states. */
export interface ServerTaskState {
  status: TaskStatus;
  task_name?: string;
  started_at?: string;
  completed_at?: string;
  failed_at?: string;
}

/** What a poll step decided: carry on with this tick, or end it here. */
export type TickOutcome = 'continue' | 'halt';

/** The detail every poller-facing window event carries. */
export interface PollerEventDetail {
  jobId?: string;
  trace?: unknown;
}
