import React from 'react';
import type { LLMJudge } from '../../../../../api/config/PromptOptimizationService';
import EvalAnswerCard from './EvalAnswerCard';
import SectionHeader from './SectionHeader';
import { sortEvalsForGrading } from './optimizeHelpers';
import type { EvalGrading } from './useEvalGrading';

interface EvalAnswersSectionProps {
  evalState: EvalGrading;
  assignedJudges: LLMJudge[];
}

/** The "Evaluation answers" list, shown once there is at least one answer. */
const EvalAnswersSection: React.FC<EvalAnswersSectionProps> = ({ evalState, assignedJudges }) => {
  const { evals } = evalState;
  if (evals.length === 0) return null;
  return (
    <>
      <SectionHeader
        title={`Evaluation answers — ${evals.filter((e) => e.assessment_count === 0).length} to grade, ${evals.filter((e) => e.assessment_count > 0).length} graded`}
        hint="Grade answers against a judge's criteria (or overall) — the next run folds your grades into that judge's guidance."
      />
      {sortEvalsForGrading(evals).map((ev) => (
        <EvalAnswerCard
          key={ev.trace_id}
          ev={ev}
          assignedJudges={assignedJudges}
          evalState={evalState}
        />
      ))}
    </>
  );
};

export default EvalAnswersSection;
