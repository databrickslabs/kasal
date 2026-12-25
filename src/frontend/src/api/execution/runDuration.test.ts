import { describe, expect, it } from 'vitest';
import type { Run } from '../../types/execution/run';
import type { Trace } from '../../types/execution/trace';
import { calculateDurationFromRunTimestamps, durationFromTraces, formatDuration, isFinishedRun, parseAsUTC } from './runDuration';

const trace = (event_type: string, created_at: string) => ({ event_type, created_at }) as Trace;

describe('formatDuration', () => {
  it.each([
    [0, '0s'], [999, '0s'], [42000, '42s'], [210000, '3.5m'], [600000, '10m'], [725000, '12m 5s'],
    [3600000, '1h'], [7380000, '2h 3m'],
  ])('%i ms reads as %s', (ms, text) => {
    expect(formatDuration(ms)).toBe(text);
  });
});

describe('run timestamps', () => {
  it('only finished runs with both timestamps have a duration', () => {
    expect(isFinishedRun({ status: 'cancelled' } as Run)).toBe(true);
    expect(isFinishedRun({ status: 'running' } as Run)).toBe(false);
    expect(isFinishedRun({} as Run)).toBe(false);
    expect(calculateDurationFromRunTimestamps({ status: 'FAILED', created_at: '2026-01-01T10:00:00', completed_at: '2026-01-01T10:00:42' } as Run)).toBe('42s');
    expect(calculateDurationFromRunTimestamps({ status: 'FAILED', created_at: '2026-01-01T10:00:00' } as Run)).toBe('-');
  });

  it('parses zone-less timestamps as UTC', () => {
    expect(parseAsUTC('2026-01-01T10:00:00').toISOString()).toBe('2026-01-01T10:00:00.000Z');
    expect(parseAsUTC('2026-01-01T10:00:00+01:00').toISOString()).toBe('2026-01-01T09:00:00.000Z');
    expect(parseAsUTC(undefined).getTime()).toBe(0);
  });
});

describe('durationFromTraces', () => {
  it('ends at the completion event, not at traces that arrive after it', () => {
    const traces = [trace('late', '2026-01-01T11:00:00'), trace('crew_completed', '2026-01-01T10:02:00'), trace('start', '2026-01-01T10:00:00')];
    expect(durationFromTraces(traces)).toBe('2.0m');
    expect(traces[0].event_type).toBe('start');
  });

  it('ends at the last trace while there is no completion event', () => {
    expect(durationFromTraces([trace('a', '2026-01-01T10:00:00'), trace('b', '2026-01-01T10:00:30')])).toBe('30s');
  });
});
