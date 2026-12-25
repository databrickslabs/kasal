import { getTabGroupId } from '../../shared/api/tabGroup';

/** The part of a start response the run events need. */
export interface StartedJob {
  job_id: string;
  execution_id?: string;
  run_name?: string;
}

interface RunStartedOptions {
  /** Prefix for the debug log lines, e.g. '[CrewExecution]'. */
  logPrefix: string;
  response: StartedJob;
  /** Name used when the response carries no run_name. Called lazily. */
  fallbackName: () => string;
  /** Extra fields on the jobCreated detail (e.g. isFlow for flows). */
  extraDetail?: Record<string, unknown>;
}

/**
 * Tells the rest of the app a run has started: the run history picks it up
 * (jobCreated), the task statuses start tracking it, and the list refreshes.
 */
export const dispatchRunStarted = ({ logPrefix, response, fallbackName, extraDetail = {} }: RunStartedOptions): void => {
  const jobCreatedEvent = new CustomEvent('jobCreated', {
    detail: {
      jobId: response.execution_id || response.job_id,
      jobName: response.run_name || fallbackName(),
      status: 'running',
      groupId: getTabGroupId(), // Include the group ID for security filtering
      ...extraDetail,
    }
  });
  console.log(`${logPrefix} Dispatching jobCreated event:`, jobCreatedEvent.detail);
  window.dispatchEvent(jobCreatedEvent);

  // Dispatch task status update event to track task statuses
  const taskStatusUpdateEvent = new CustomEvent('taskStatusUpdate', {
    detail: {
      jobId: response.execution_id || response.job_id
    }
  });
  console.log(`${logPrefix} Dispatching taskStatusUpdate event:`, taskStatusUpdateEvent.detail);
  window.dispatchEvent(taskStatusUpdateEvent);

  // Also dispatch the standard refreshRunHistory event
  window.dispatchEvent(new CustomEvent('refreshRunHistory'));
};
