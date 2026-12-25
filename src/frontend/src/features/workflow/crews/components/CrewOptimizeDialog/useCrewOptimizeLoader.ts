import { useEffect, useRef, useState } from 'react';
import { ModelService } from '../../../../../api/config/ModelService';
import { POLL_INTERVAL_MS } from './constants';
import type { CrewJudges } from './useCrewJudges';
import type { EvalGrading } from './useEvalGrading';
import type { OptimizeRuns } from './useOptimizeRuns';
import type { SetError } from './optimizeHelpers';

interface UseCrewOptimizeLoaderOptions {
  open: boolean;
  setError: SetError;
  hasActiveRun: boolean;
  runs: OptimizeRuns;
  evals: EvalGrading;
  judges: CrewJudges;
}

/** Loads the dialog's data each time it opens and polls while a run is active.
 *  Effects keep their original order: open/load first, then polling. */
export const useCrewOptimizeLoader = ({
  open,
  setError,
  hasActiveRun,
  runs,
  evals,
  judges,
}: UseCrewOptimizeLoaderOptions) => {
  const [models, setModels] = useState<string[]>([]);
  const pollRef = useRef<number | null>(null);
  const { refreshRuns, setRuns, setExpandedRun } = runs;
  const { refreshEvals, setEvals, setExpandedEval } = evals;
  const { refreshJudges } = judges;

  useEffect(() => {
    if (!open) return;
    // Clear the previous crew's data FIRST — the dialog is a persistent
    // component, and stale runs/evals from the last-opened crew would render
    // until the (multi-second) MLflow fetch for this crew lands.
    setRuns([]);
    setEvals([]);
    setExpandedRun(null);
    setExpandedEval(null);
    setError(null);
    void refreshRuns();
    void refreshEvals();
    void refreshJudges();
    (async () => {
      try {
        const enabled = await ModelService.getInstance().getEnabledModels();
        setModels(Object.keys(enabled));
      } catch {
        setModels([]);
      }
    })();
  }, [
    open,
    refreshRuns,
    refreshEvals,
    refreshJudges,
    setRuns,
    setEvals,
    setExpandedRun,
    setExpandedEval,
    setError,
  ]);

  useEffect(() => {
    if (!open || !hasActiveRun) return;
    pollRef.current = window.setInterval(() => {
      void refreshRuns();
      void refreshEvals();
    }, POLL_INTERVAL_MS);
    return () => {
      if (pollRef.current) window.clearInterval(pollRef.current);
    };
  }, [open, hasActiveRun, refreshRuns, refreshEvals]);

  return { models };
};
