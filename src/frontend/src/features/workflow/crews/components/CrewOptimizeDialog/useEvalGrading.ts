import { Dispatch, SetStateAction, useCallback, useState } from 'react';
import { toast } from 'react-hot-toast';
import {
  CrewEval,
  LLMJudge,
  PromptOptimizationService,
} from '../../../../../api/config/PromptOptimizationService';
import { feedbackComment, feedbackRegistryName, SetError } from './optimizeHelpers';

/** Per-trace grading inputs, keyed by trace id. */
export interface EvalGradingState {
  grade: Record<string, number>;
  comment: Record<string, string>;
  expectation: Record<string, string>;
  judge: Record<string, string>;
  setGrade: Dispatch<SetStateAction<Record<string, number>>>;
  setComment: Dispatch<SetStateAction<Record<string, string>>>;
  setExpectation: Dispatch<SetStateAction<Record<string, string>>>;
  setJudge: Dispatch<SetStateAction<Record<string, string>>>;
}

interface UseEvalGradingOptions {
  crewId: string | null;
  setError: SetError;
  assignedJudges: LLMJudge[];
}

/** Evaluation answers (local MLflow traces) for one crew, and grading them. */
export const useEvalGrading = ({ crewId, setError, assignedJudges }: UseEvalGradingOptions) => {
  const [evals, setEvals] = useState<CrewEval[]>([]);
  const [expandedEval, setExpandedEval] = useState<string | null>(null);
  const [evalGrade, setEvalGrade] = useState<Record<string, number>>({});
  const [evalComment, setEvalComment] = useState<Record<string, string>>({});
  const [evalExpectation, setEvalExpectation] = useState<Record<string, string>>({});
  const [evalJudge, setEvalJudge] = useState<Record<string, string>>({});
  const [submittingEval, setSubmittingEval] = useState<string | null>(null);

  const refreshEvals = useCallback(async () => {
    if (!crewId) return;
    try {
      setEvals(await PromptOptimizationService.listCrewEvals(crewId));
    } catch {
      setEvals([]);
    }
  }, [crewId]);

  const handleEvalFeedback = async (traceId: string) => {
    const grade = evalGrade[traceId];
    const expectation = (evalExpectation[traceId] || '').trim();
    if (grade === undefined && !expectation) return;
    setSubmittingEval(traceId);
    try {
      // The grade goes out under the judge's registry name so it can later
      // ALIGN that judge; the judge attribution rides in the comment.
      const judge = evalJudge[traceId] || 'overall';
      await PromptOptimizationService.addEvalFeedback(
        traceId,
        grade,
        feedbackComment(judge, evalComment[traceId] || ''),
        expectation || undefined,
        feedbackRegistryName(judge, assignedJudges),
      );
      toast.success('Assessment saved — the next run will use it');
      await refreshEvals();
      setExpandedEval(null);
    } catch {
      setError('Failed to save the assessment');
    } finally {
      setSubmittingEval(null);
    }
  };

  const grading: EvalGradingState = {
    grade: evalGrade,
    comment: evalComment,
    expectation: evalExpectation,
    judge: evalJudge,
    setGrade: setEvalGrade,
    setComment: setEvalComment,
    setExpectation: setEvalExpectation,
    setJudge: setEvalJudge,
  };

  return {
    evals,
    setEvals,
    expandedEval,
    setExpandedEval,
    submittingEval,
    grading,
    refreshEvals,
    handleEvalFeedback,
  };
};

export type EvalGrading = ReturnType<typeof useEvalGrading>;
