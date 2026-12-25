import { useCallback, useRef, useState } from 'react';
import { toast } from 'react-hot-toast';
import {
  PromptOptimizationRun,
  PromptOptimizationService,
} from '../../../../../api/config/PromptOptimizationService';
import type { BuiltinJudgesState } from '../../hooks/useBuiltinJudges';
import type { CrewLabelsState } from '../../hooks/useCrewLabels';
import { errorDetail, SetError } from './optimizeHelpers';

export interface StartRunInputs {
  model: string;
  judgeModel: string;
  guidance: string;
  budget: number;
  builtin: BuiltinJudgesState;
  labels: CrewLabelsState;
}

interface UseOptimizeRunsOptions {
  crewId: string | null;
  setError: SetError;
}

/** Optimization runs for one crew: the list, its polling refresh, and the
 *  start / stop / delete / apply / revert actions on each run. */
export const useOptimizeRuns = ({ crewId, setError }: UseOptimizeRunsOptions) => {
  const [runs, setRuns] = useState<PromptOptimizationRun[]>([]);
  const [expandedRun, setExpandedRun] = useState<string | null>(null);
  const [starting, setStarting] = useState(false);
  const [applying, setApplying] = useState<string | null>(null);
  const [cancelling, setCancelling] = useState<string | null>(null);
  const [deleting, setDeleting] = useState<string | null>(null);
  // Run ids whose failure we've already surfaced, so a background run that ends
  // in 'failed' is hoisted to the banner + auto-expanded exactly ONCE — not
  // re-raised on every poll (which would fight the user dismissing it).
  const surfacedFailuresRef = useRef<Set<string>>(new Set());

  const refreshRuns = useCallback(async () => {
    if (!crewId) return;
    try {
      const all = await PromptOptimizationService.listRuns();
      const mine = all.filter((r) => r.kind === 'crew' && r.crew_id === crewId);
      setRuns(mine);
      // A background run fails asynchronously (e.g. a Unity Catalog permission
      // error), so its error only lives on the run row. Surface it the way a
      // synchronous start failure would: hoist it to the top banner and expand
      // the row so the detail is visible without a click — once per run.
      const failed = mine.find(
        (r) => r.status === 'failed' && r.error && !surfacedFailuresRef.current.has(r.run_id),
      );
      if (failed) {
        surfacedFailuresRef.current.add(failed.run_id);
        setError(failed.error || 'Optimization run failed');
        setExpandedRun(failed.run_id);
      }
    } catch {
      /* transient */
    }
  }, [crewId, setError]);

  const start = async (inputs: StartRunInputs) => {
    if (!crewId) return;
    setStarting(true);
    setError(null);
    try {
      const started = await PromptOptimizationService.startCrewOptimization({
        crew_id: crewId,
        model: inputs.model || undefined,
        judge_model: inputs.judgeModel || undefined,
        guidance: inputs.guidance || undefined,
        max_metric_calls: inputs.budget,
        builtin_judges: inputs.builtin.selected.length ? inputs.builtin.selected : undefined,
        labels: inputs.labels.payload(),
      });
      inputs.labels.setSkipped(started.skipped_judges || []);
      setExpandedRun(started.run_id);
      await refreshRuns();
    } catch (e: unknown) {
      setError(errorDetail(e) || 'Failed to start crew optimization');
    } finally {
      setStarting(false);
    }
  };

  const handleCancel = async (runId: string) => {
    setCancelling(runId);
    try {
      await PromptOptimizationService.cancelRun(runId);
      toast.success('Stopping — the current execution finishes first');
      await refreshRuns();
    } catch {
      setError('Failed to request stop');
    } finally {
      setCancelling(null);
    }
  };

  const handleDelete = async (runId: string) => {
    setDeleting(runId);
    try {
      await PromptOptimizationService.deleteRun(runId);
      // A deleted run no longer counts as active, so its failure banner (if any)
      // should not keep re-surfacing.
      surfacedFailuresRef.current.delete(runId);
      toast.success('Run deleted');
      await refreshRuns();
    } catch {
      setError('Failed to delete the run');
    } finally {
      setDeleting(null);
    }
  };

  const handleApply = async (runId: string) => {
    setApplying(runId);
    try {
      await PromptOptimizationService.applyRun(runId);
      toast.success('Optimized prompts applied to the crew');
      await refreshRuns();
    } catch {
      setError('Failed to apply the optimized prompts');
    } finally {
      setApplying(null);
    }
  };

  const handleRevert = async (runId: string) => {
    setApplying(runId);
    try {
      await PromptOptimizationService.revertRun(runId);
      toast.success("The crew's prompts before this apply have been restored");
      await refreshRuns();
    } catch {
      setError('Failed to revert the applied prompts');
    } finally {
      setApplying(null);
    }
  };

  return {
    runs,
    setRuns,
    expandedRun,
    setExpandedRun,
    starting,
    applying,
    cancelling,
    deleting,
    refreshRuns,
    start,
    handleCancel,
    handleDelete,
    handleApply,
    handleRevert,
  };
};

export type OptimizeRuns = ReturnType<typeof useOptimizeRuns>;
