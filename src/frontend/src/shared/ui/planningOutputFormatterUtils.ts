

/**
 * Tries to parse content as JSON planning output with list_of_plans_per_task
 */
export const parseJsonPlanningOutput = (content: unknown): JsonPlanningOutput | null => {
  if (!content || typeof content !== 'string') return null;

  try {
    const parsed = JSON.parse(content);
    if (
      parsed &&
      typeof parsed === 'object' &&
      Array.isArray(parsed.list_of_plans_per_task) &&
      parsed.list_of_plans_per_task.length > 0 &&
      parsed.list_of_plans_per_task.every(
        (item: unknown) =>
          item &&
          typeof item === 'object' &&
          'task' in (item as Record<string, unknown>) &&
          'plan' in (item as Record<string, unknown>)
      )
    ) {
      return parsed as JsonPlanningOutput;
    }
  } catch {
    // Not valid JSON, continue to check other formats
  }

  return null;
};

/**
 * Detects if content is CrewAI planning output
 */
export const isPlanningOutput = (content: unknown): boolean => {
  if (!content || typeof content !== 'string') return false;

  // Check for JSON format with list_of_plans_per_task
  if (parseJsonPlanningOutput(content)) {
    return true;
  }

  // Check for legacy planning output markers (Task Number X format)
  const hasTaskNumber = /Task Number \d+/i.test(content);
  const hasTaskDescription = /"task_description":/i.test(content);
  const hasAgent = /"agent":/i.test(content);
  const hasPlanSummary = /Based on these tasks summary/i.test(content);

  // Need at least task number + one other marker to be considered planning output
  return hasTaskNumber && (hasTaskDescription || hasAgent || hasPlanSummary);
};

export interface JsonPlanningOutput {
  list_of_plans_per_task: PlanTaskEntry[];
}

export interface PlanTaskEntry {
  task: string;
  plan: string;
}
