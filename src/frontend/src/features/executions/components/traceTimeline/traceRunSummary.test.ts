import { describe, expect, it } from 'vitest';
import type { ProcessedTraces } from '../../../../types/execution/trace';
import { buildRunSummaryItems, computeRunSummaryStats } from './traceRunSummary';

const ts = new Date('2026-01-01T00:00:00.000Z');
const event = (type: string) => ({ type, description: type, timestamp: ts });
const task = (events: { type: string }[], unassigned = false) => ({
  taskName: 'T', startTime: ts, endTime: ts, duration: 1, events: events.map((e) => event(e.type)), unassigned,
});

const traces = {
  totalDuration: 5000,
  agents: [
    {
      agent: 'A', startTime: ts, endTime: ts, duration: 1,
      tasks: [
        task([{ type: 'llm_request' }, { type: 'tool' }, { type: 'memory_write' }]),
        task([{ type: 'llm' }, { type: 'tool_result' }], true),
      ],
    },
    { agent: 'B', startTime: ts, endTime: ts, duration: 1, tasks: [task([{ type: 'mcp_tool_result' }])] },
  ],
  globalEvents: { start: [], end: [] },
  crewSections: [],
  timelineItems: [],
} as unknown as ProcessedTraces;

const fmt = (ms: number) => `${ms}ms`;

describe('computeRunSummaryStats', () => {
  it('returns null without traces or agents', () => {
    expect(computeRunSummaryStats(null)).toBeNull();
    expect(computeRunSummaryStats({ ...traces, agents: [] })).toBeNull();
  });

  it('counts calls, memory ops and assigned tasks', () => {
    expect(computeRunSummaryStats(traces)).toEqual({
      totalDuration: 5000,
      agentCount: 2,
      taskCount: 2,
      llmCalls: 2,
      toolCalls: 1,
      memoryOps: 1,
    });
  });

  it('falls back to result rows when no tool calls were emitted', () => {
    const resultsOnly = {
      ...traces,
      agents: [{ agent: 'A', startTime: ts, endTime: ts, duration: 1, tasks: [task([{ type: 'tool_result' }, { type: 'mcp_tool_result' }])] }],
    } as unknown as ProcessedTraces;
    expect(computeRunSummaryStats(resultsOnly)?.toolCalls).toBe(2);
  });
});

describe('buildRunSummaryItems', () => {
  it('returns no items without stats', () => {
    expect(buildRunSummaryItems(null, fmt)).toEqual([]);
  });

  it('pluralises and skips zero counts', () => {
    const stats = computeRunSummaryStats(traces);
    expect(buildRunSummaryItems(stats, fmt)).toEqual([
      '5000ms total',
      '2 agents',
      '2 tasks',
      '2 LLM calls',
      '1 tool call',
      '1 memory op',
    ]);
  });

  it('omits the total when there is no duration and singular counts stay singular', () => {
    const stats = { totalDuration: undefined, agentCount: 1, taskCount: 0, llmCalls: 0, toolCalls: 0, memoryOps: 0 };
    expect(buildRunSummaryItems(stats, fmt)).toEqual(['1 agent']);
  });
});
