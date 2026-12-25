import { describe, it, expect } from 'vitest';
import type { Trace } from '../../../../types/execution/trace';
import { getTaskId, isErrorTrace, isRunLevel, isSpineSourced } from './traceClassify';

const trace = (overrides: Partial<Trace>): Trace => ({
  id: 1,
  event_source: 'Worker',
  event_context: 'ctx',
  event_type: 'llm_call',
  output: null,
  created_at: '2026-01-01T00:00:00Z',
  ...overrides,
});

describe('traceClassify', () => {
  it.each([
    'flow_started', 'flow_completed', 'crew_started', 'execution_started',
    'crew_completed', 'execution_completed', 'crew_checkpoint_restored',
    'task_checkpoint_restored', 'flow_checkpoint_saved', 'checkpoint_unit_saved',
  ])('treats %s as run-level whatever its event_source', (eventType) => {
    expect(isRunLevel(trace({ event_type: eventType, event_source: 'Worker' }))).toBe(true);
  });

  it('never treats agent work as run-level, even from a crew source', () => {
    expect(isRunLevel(trace({ event_type: 'task_started', event_source: 'crew' }))).toBe(false);
  });

  it('reads the task id from the trace, then its metadata, then extra_data', () => {
    expect(getTaskId(trace({ task_id: 'own', trace_metadata: { task_id: 'meta' } }))).toBe('own');
    expect(getTaskId(trace({ trace_metadata: { task_id: 'meta' }, extra_data: { task_id: 'extra' } }))).toBe('meta');
    expect(getTaskId(trace({ extra_data: { task_id: 'extra' } }))).toBe('extra');
    expect(getTaskId(trace({}))).toBeNull();
  });

  it('spots errors by event type and machinery by source', () => {
    expect(isErrorTrace(trace({ event_type: 'task_failed' }))).toBe(true);
    expect(isErrorTrace(trace({ event_type: 'llm_error' }))).toBe(true);
    expect(isErrorTrace(trace({ event_type: 'llm_call' }))).toBe(false);
    expect(isSpineSourced(trace({ event_source: 'Crew' }))).toBe(true);
    expect(isSpineSourced(trace({ event_context: 'task_management' }))).toBe(true);
    expect(isSpineSourced(trace({ event_source: 'Worker' }))).toBe(false);
  });
});
