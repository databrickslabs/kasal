import { useCallback, useEffect, useRef, useState } from 'react';
import { toast } from 'react-hot-toast';
import { apiClient } from '../../../../shared/api/client';
import { useBuilderExecutionControls } from '../../../../store/builderExecutionControls';
import type { WorkflowChatProps } from '../types';

type BuilderMode = NonNullable<WorkflowChatProps['builderMode']>;

/** The run event each final stop status reports, as the poller would. */
const STOP_EVENTS = new Map([
  ['completed', 'jobCompleted'],
  ['failed', 'jobFailed'],
  ['stopped', 'jobStopped'],
  ['cancelled', 'jobStopped'],
]);

async function requestGracefulStop(jobId: string) {
  const { data } = await apiClient.post(`/executions/${jobId}/stop`, {
    stop_type: 'graceful',
    reason: 'Stopped by user',
    preserve_partial_results: true,
  });
  const status = String(data.status || '').toLowerCase();
  const event = STOP_EVENTS.get(status);
  if (event) window.dispatchEvent(new CustomEvent(event, {
    detail: { jobId, status, result: data.partial_results, partialResults: data.partial_results, error: data.message },
  }));
}

/**
 * Publishes the canvas's Stop control for the running job. A job is stopped
 * once at a time; a failed stop leaves the run active so it can be retried.
 */
export function useStopExecution(layout: WorkflowChatProps['layout'], builderMode: BuilderMode, executingJobId: string | null) {
  const stoppingJobs = useRef(new Set<string>());
  const [stoppingJobId, setStoppingJobId] = useState<string | null>(null);
  const isStopping = !!executingJobId && stoppingJobId === executingJobId;
  const handleStopExecution = useCallback(async () => {
    const jobId = executingJobId;
    if (!jobId || stoppingJobs.current.has(jobId)) return;
    stoppingJobs.current.add(jobId);
    setStoppingJobId(jobId);
    try {
      await requestGracefulStop(jobId);
    } catch {
      toast.error('Could not stop execution. Please try again.');
    } finally {
      stoppingJobs.current.delete(jobId);
      setStoppingJobId(current => current === jobId ? null : current);
    }
  }, [executingJobId]);

  useEffect(() => {
    if (layout !== 'canvas') return;
    const control = executingJobId ? { jobId: executingJobId, stopping: isStopping, stop: handleStopExecution } : null;
    useBuilderExecutionControls.setState({ [builderMode]: control });
    return () => {
      if (useBuilderExecutionControls.getState()[builderMode] === control) {
        useBuilderExecutionControls.setState({ [builderMode]: null });
      }
    };
  }, [layout, builderMode, executingJobId, isStopping, handleStopExecution]);
}
