import { useCallback, useState } from 'react';
import { toast } from 'react-hot-toast';
import {
  JudgeAlignment,
  JudgeRegistryInfo,
  LLMJudge,
  PromptOptimizationService,
} from '../../../../../api/config/PromptOptimizationService';
import { crewPrefixOf, errorDetail, SetError } from './optimizeHelpers';

interface UseCrewJudgesOptions {
  crewId: string | null;
  setError: SetError;
  runJudgeModel: string;
}

/** Custom LLM judges for one crew: the registry listing, criteria creation,
 *  assignment to the crew, and alignment against graded answers. */
export const useCrewJudges = ({ crewId, setError, runJudgeModel }: UseCrewJudgesOptions) => {
  const [judges, setJudges] = useState<LLMJudge[]>([]);
  const [judgeRegistry, setJudgeRegistry] = useState<JudgeRegistryInfo | null>(null);
  const [showJudgeForm, setShowJudgeForm] = useState(false);
  const [judgeName, setJudgeName] = useState('');
  const [judgeCriteria, setJudgeCriteria] = useState('');
  const [savingJudge, setSavingJudge] = useState(false);
  const [aligning, setAligning] = useState<string | null>(null);
  const [alignments, setAlignments] = useState<Record<string, JudgeAlignment>>({});

  const refreshJudges = useCallback(async () => {
    try {
      setJudges(await PromptOptimizationService.listJudges());
    } catch (e: unknown) {
      // An unreachable registry must not read as "no judges yet".
      setJudges([]);
      setError(errorDetail(e) || 'Judges could not be loaded from the MLflow prompt registry');
    }
    try {
      setJudgeRegistry(await PromptOptimizationService.judgeRegistryInfo());
    } catch {
      setJudgeRegistry(null);
    }
  }, [setError]);

  const handleCreateJudge = async () => {
    if (!crewId) return;
    setSavingJudge(true);
    try {
      // Created from a crew's dialog → assigned to THIS crew.
      await PromptOptimizationService.createJudge(
        judgeName,
        judgeCriteria,
        runJudgeModel || undefined,
        crewId,
      );
      toast.success('Judge created — it will grade the next optimization run');
      setJudgeName('');
      setJudgeCriteria('');
      setShowJudgeForm(false);
      await refreshJudges();
    } catch (e: unknown) {
      setError(errorDetail(e) || 'Failed to create judge');
    } finally {
      setSavingJudge(false);
    }
  };

  const handleUnassignJudge = async (fullName: string) => {
    try {
      // Deleting the crew-scoped copy unassigns; a library original remains.
      await PromptOptimizationService.deleteJudge(fullName);
      await refreshJudges();
    } catch {
      setError('Failed to unassign judge');
    }
  };

  const handleAlignJudge = async (judge: LLMJudge) => {
    if (!crewId) return;
    const fullName = judge.full_name || judge.name;
    setAligning(fullName);
    setError(null);
    try {
      const result = await PromptOptimizationService.alignJudge(fullName, crewId);
      setAlignments((prev) => ({ ...prev, [fullName]: result }));
      await refreshJudges();
      toast.success(
        `Judge "${judge.name}" aligned to ${result.traces_used} graded answer${
          result.traces_used === 1 ? '' : 's'
        }`,
      );
    } catch (e: unknown) {
      setError(errorDetail(e) || 'Failed to align the judge');
    } finally {
      setAligning(null);
    }
  };

  const handleAssignJudge = async (name: string) => {
    if (!crewId) return;
    try {
      await PromptOptimizationService.assignJudge(name, crewId);
      toast.success(`Judge "${name}" assigned to this crew`);
      await refreshJudges();
    } catch {
      setError('Failed to assign judge');
    }
  };

  const dismissAlignment = (fullName: string) =>
    setAlignments((prev) => {
      const rest = { ...prev };
      delete rest[fullName];
      return rest;
    });

  // Judges split by scope: this crew's copies, and library judges not yet assigned.
  const crewPrefix = crewPrefixOf(crewId);
  const assignedJudges = judges.filter((j) => j.crew_id === crewPrefix);
  const libraryJudges = judges.filter(
    (j) => !j.crew_id && !assignedJudges.some((a) => a.name === j.name),
  );

  return {
    judges,
    judgeRegistry,
    assignedJudges,
    libraryJudges,
    refreshJudges,
    showJudgeForm,
    toggleJudgeForm: () => setShowJudgeForm((v) => !v),
    judgeName,
    setJudgeName,
    judgeCriteria,
    setJudgeCriteria,
    savingJudge,
    handleCreateJudge,
    handleUnassignJudge,
    handleAlignJudge,
    handleAssignJudge,
    aligning,
    alignments,
    dismissAlignment,
  };
};

export type CrewJudges = ReturnType<typeof useCrewJudges>;
