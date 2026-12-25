import type { ProcessedTraces } from '../../../../types/execution/trace';

export interface RunSummaryStats {
  totalDuration: ProcessedTraces['totalDuration'];
  agentCount: number;
  taskCount: number;
  llmCalls: number;
  toolCalls: number;
  memoryOps: number;
}

// Compact run summary derived from the already-processed traces.
export function computeRunSummaryStats(
  processedTraces: ProcessedTraces | null
): RunSummaryStats | null {
  if (!processedTraces || processedTraces.agents.length === 0) return null;

  let llmCalls = 0;
  let toolCalls = 0;
  let toolResults = 0;
  let memoryOps = 0;
  let taskCount = 0;

  const countEvent = (type: string) => {
    if (type === 'llm' || type === 'llm_request') llmCalls++;
    else if (type === 'tool' || type === 'mcp_tool') toolCalls++;
    else if (type === 'tool_result' || type === 'mcp_tool_result') toolResults++;
    else if (type.startsWith('memory')) memoryOps++;
  };

  processedTraces.agents.forEach((agent) => {
    agent.tasks.forEach((task) => {
      if (!task.unassigned) taskCount++;
      task.events.forEach((e) => countEvent(e.type));
    });
  });

  return {
    totalDuration: processedTraces.totalDuration,
    agentCount: processedTraces.agents.length,
    taskCount,
    llmCalls,
    // Tool "(input)"/"(output)" rows come in pairs — count calls, falling
    // back to result rows for paths that only emit results.
    toolCalls: toolCalls > 0 ? toolCalls : toolResults,
    memoryOps,
  };
}

export function buildRunSummaryItems(
  summaryStats: RunSummaryStats | null,
  formatDuration: (ms: number) => string
): string[] {
  if (!summaryStats) return [];
  const plural = (n: number, word: string) => `${n} ${word}${n !== 1 ? 's' : ''}`;
  const items: string[] = [];
  if (summaryStats.totalDuration != null) {
    items.push(`${formatDuration(summaryStats.totalDuration)} total`);
  }
  items.push(plural(summaryStats.agentCount, 'agent'));
  if (summaryStats.taskCount > 0) items.push(plural(summaryStats.taskCount, 'task'));
  if (summaryStats.llmCalls > 0) items.push(plural(summaryStats.llmCalls, 'LLM call'));
  if (summaryStats.toolCalls > 0) items.push(plural(summaryStats.toolCalls, 'tool call'));
  if (summaryStats.memoryOps > 0) items.push(plural(summaryStats.memoryOps, 'memory op'));
  return items;
}
