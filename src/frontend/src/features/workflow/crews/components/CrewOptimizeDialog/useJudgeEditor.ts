import { useState } from 'react';
import { toast } from 'react-hot-toast';
import {
  LLMJudge,
  PromptOptimizationService,
} from '../../../../../api/config/PromptOptimizationService';
import { errorDetail, SetError } from './optimizeHelpers';

interface UseJudgeEditorOptions {
  setError: SetError;
  refreshJudges: () => Promise<void>;
}

/** Editing a judge's criteria/model, and deleting a library judge. */
export const useJudgeEditor = ({ setError, refreshJudges }: UseJudgeEditorOptions) => {
  const [editJudge, setEditJudge] = useState<LLMJudge | null>(null);
  const [editInstructions, setEditInstructions] = useState('');
  const [editModel, setEditModel] = useState('');
  const [savingEdit, setSavingEdit] = useState(false);
  const [deleteJudgeTarget, setDeleteJudgeTarget] = useState<LLMJudge | null>(null);
  const [deletingJudge, setDeletingJudge] = useState(false);

  const openEditJudge = (judge: LLMJudge) => {
    setEditJudge(judge);
    setEditInstructions(judge.instructions || '');
    // Empty = keep the judge's current model; the stored value is an MLflow
    // model URI, not a Kasal model key, so there is no reliable reverse map.
    setEditModel('');
  };

  const handleUpdateJudge = async () => {
    if (!editJudge) return;
    setSavingEdit(true);
    try {
      await PromptOptimizationService.updateJudge(
        editJudge.full_name || editJudge.name,
        { instructions: editInstructions, model: editModel || undefined },
      );
      toast.success(
        editJudge.crew_id
          ? `Judge "${editJudge.name}" updated — the next run uses the new version`
          : `Library judge "${editJudge.name}" updated`,
      );
      setEditJudge(null);
      await refreshJudges();
    } catch (e: unknown) {
      setError(errorDetail(e) || 'Failed to update judge');
    } finally {
      setSavingEdit(false);
    }
  };

  const handleDeleteLibraryJudge = async () => {
    if (!deleteJudgeTarget) return;
    setDeletingJudge(true);
    try {
      await PromptOptimizationService.deleteJudge(
        deleteJudgeTarget.full_name || deleteJudgeTarget.name,
      );
      toast.success(`Judge "${deleteJudgeTarget.name}" deleted`);
      setDeleteJudgeTarget(null);
      await refreshJudges();
    } catch {
      setError('Failed to delete judge');
    } finally {
      setDeletingJudge(false);
    }
  };

  return {
    editJudge,
    setEditJudge,
    editInstructions,
    setEditInstructions,
    editModel,
    setEditModel,
    savingEdit,
    openEditJudge,
    handleUpdateJudge,
    deleteJudgeTarget,
    setDeleteJudgeTarget,
    deletingJudge,
    handleDeleteLibraryJudge,
  };
};

export type JudgeEditor = ReturnType<typeof useJudgeEditor>;
