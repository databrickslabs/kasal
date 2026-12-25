import type {
  CrewEval,
  LLMJudge,
  PromptOptimizationRun,
} from '../../../../../api/config/PromptOptimizationService';

export type SetError = (message: string | null) => void;

/** The first meaningful line of a (often multi-line traceback) error, for the
 *  top banner — the expanded run row still shows the full text. Keeps the two
 *  surfaces from both dumping the entire traceback. */
export const errorSummary = (err: string): string => {
  const first = err
    .split('\n')
    .map((l) => l.trim())
    .find((l) => l.length > 0);
  const line = first || err.trim();
  return line.length > 300 ? `${line.slice(0, 300)}…` : line;
};

export const statusColor = (
  status: PromptOptimizationRun['status'],
): 'default' | 'info' | 'success' | 'error' | 'warning' => {
  switch (status) {
    case 'completed':
      return 'success';
    case 'failed':
      return 'error';
    case 'cancelled':
      return 'warning';
    case 'running':
      return 'info';
    default:
      return 'default';
  }
};

/** Human label for a flattened crew field key like "agent.<id>.role". */
export const fieldLabel = (key: string): string => {
  const [kind, , field] = key.split('.', 3);
  return `${kind} ${field?.replace('_', ' ') ?? key}`;
};

/** The server's `detail` message from an axios-shaped error, if any. */
export const errorDetail = (e: unknown): string | undefined =>
  (e as { response?: { data?: { detail?: string } } })?.response?.data?.detail;

/** Fields whose optimized text differs from the baseline. */
export const changedFields = (run: PromptOptimizationRun): string[] => {
  const baseline = run.baseline_fields || {};
  const optimized = run.optimized_fields || {};
  return Object.keys(optimized).filter(
    (k) => optimized[k] && optimized[k] !== baseline[k],
  );
};

/** Un-graded answers first, then the most recent within each group. */
export const sortEvalsForGrading = (evals: CrewEval[]): CrewEval[] =>
  [...evals].sort((a, b) =>
    a.assessment_count === b.assessment_count
      ? (b.timestamp_ms || 0) - (a.timestamp_ms || 0)
      : a.assessment_count - b.assessment_count,
  );

/** Feedback comment; a per-judge grade carries its judge in the text so the
 *  harvesting step can attribute it. */
export const feedbackComment = (judge: string, note: string): string | undefined =>
  judge === 'overall' ? note || undefined : `[judge: ${judge}] ${note}`.trim();

/** The judge's registry name when the grade is for an assigned judge. */
export const feedbackRegistryName = (
  judge: string,
  assignedJudges: LLMJudge[],
): string | undefined => {
  const selected = assignedJudges.find((j) => j.name === judge);
  return selected ? selected.full_name || selected.name : undefined;
};

/** The crew-scoped judge name prefix used by the judge registry. */
export const crewPrefixOf = (crewId: string | null): string =>
  crewId ? crewId.replace(/-/g, '').slice(0, 12) : '';
