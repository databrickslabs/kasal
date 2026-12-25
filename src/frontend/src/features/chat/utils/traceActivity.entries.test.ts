/**
 * buildTraceEntry and its argument helpers (toolMatchKey, summarizeArgs): how a
 * raw execution trace becomes a chat activity pill. Checkpoint and memory-query
 * cases live in traceActivity.checkpoint.test.ts / traceActivity.memoryQuery.test.ts.
 */
import { describe, it, expect } from 'vitest';
import { buildTraceEntry, summarizeArgs, toolMatchKey } from './traceActivity';

describe('toolMatchKey', () => {
  it('normalizes name and joins string/number arg values', () => {
    expect(toolMatchKey('My Tool', '{"q":"hello","n":3}')).toBe('mytool::hello|3');
  });
  it('handles object args', () => {
    expect(toolMatchKey('T', { a: 'x' })).toBe('t::x');
  });
  it('handles invalid JSON args and nullish name', () => {
    expect(toolMatchKey(null, 'not json')).toBe('::');
    expect(toolMatchKey('T', '')).toBe('t::');
  });
});

describe('summarizeArgs', () => {
  it('returns undefined for falsy args', () => {
    expect(summarizeArgs('')).toBeUndefined();
    expect(summarizeArgs(undefined)).toBeUndefined();
  });
  it('joins string values from JSON', () => {
    expect(summarizeArgs('{"q":"hello"}')).toBe('hello');
  });
  it('falls back to the raw string on invalid JSON', () => {
    expect(summarizeArgs('plainstring')).toBe('plainstring');
  });
  it('returns undefined when invalid JSON is not a string', () => {
    // an object that JSON.parse path skips; no string values -> undefined
    expect(summarizeArgs({ n: 5 })).toBeUndefined();
  });
  it('truncates long values', () => {
    const long = 'a'.repeat(100);
    expect(summarizeArgs(JSON.stringify({ q: long }))?.endsWith('…')).toBe(true);
  });
  it('returns undefined when no string values present', () => {
    expect(summarizeArgs('{"n":1}')).toBeUndefined();
  });
  it('returns undefined for args that are neither string nor object', () => {
    expect(summarizeArgs(5 as unknown)).toBeUndefined();
  });
  it('surfaces only the meaningful query, not a CSV of every argument', () => {
    // The real-world search args that read as ", 10, 30, Switzerland news today, CH, …".
    const args = JSON.stringify({
      max_results: 10, max_chars: 30, query: 'Switzerland news today',
      country: 'CH', safesearch: 'moderate', markdown: true, freshness: 'day', lang: 'en',
    });
    expect(summarizeArgs(args)).toBe('Switzerland news today');
  });
  it('summarizes a list of visited pages as a count', () => {
    expect(summarizeArgs(JSON.stringify(['https://a.com/1', 'https://b.com/2', 'https://c.com/3']))).toBe('3 pages');
    expect(summarizeArgs(JSON.stringify({ urls: ['https://a.com/1', 'https://b.com/2'] }))).toBe('2 pages');
  });
  it('uses the longest string value when no preferred field is present', () => {
    expect(summarizeArgs(JSON.stringify({ code: 'US', note: 'a much longer descriptive value' }))).toBe('a much longer descriptive value');
  });
});

describe('buildTraceEntry — status events and noise', () => {
  it('filters llm_retry and task_started as noise', () => {
    expect(buildTraceEntry('x', { event_type: 'llm_retry' })).toBeNull();
    expect(buildTraceEntry('x', { event_type: 'task_started' })).toBeNull();
  });

  it('filters empty messages', () => {
    expect(buildTraceEntry('   ', {})).toBeNull();
  });
  it('filters raw JSON id payloads', () => {
    expect(buildTraceEntry('{"id": 42, "x": 1}', {})).toBeNull();
  });
  it('filters short single-token fragments', () => {
    expect(buildTraceEntry('_usage', {})).toBeNull();
  });
  it('filters generic "Calling tools" pings', () => {
    expect(buildTraceEntry('Calling tools.', {})).toBeNull();
  });
  it('builds an event with truncation for long messages', () => {
    const long = 'word '.repeat(40);
    const e = buildTraceEntry(long, {});
    expect(e?.kind).toBe('event');
    expect(e?.detail).toBe(long.trim());
    expect(e?.label.endsWith('…')).toBe(true);
  });
  it('builds a short event without truncation', () => {
    const e = buildTraceEntry('a readable status line', {});
    expect(e?.kind).toBe('event');
    expect(e?.detail).toBeUndefined();
  });
});

describe('buildTraceEntry — tool calls and results', () => {
  it('builds a tool_call from tool_usage', () => {
    const e = buildTraceEntry('', {
      event_type: 'tool_usage',
      event_source: 'agent',
      output: { extra_data: { tool_name: 'Search', tool_args: '{"q":"hi"}' } },
    });
    expect(e?.kind).toBe('tool_call');
    expect(e?.label).toBe('Search');
  });

  it('uses default tool label when missing', () => {
    const e = buildTraceEntry('', { event_type: 'tool_usage', output: {} });
    expect(e?.label).toBe('tool');
  });
  it('tolerates a non-JSON string output (asObject parse failure)', () => {
    const e = buildTraceEntry('', { event_type: 'tool_usage', output: 'not valid json {' });
    expect(e?.label).toBe('tool'); // parse failed → treated as empty object
  });
  it('parses a JSON-string output into an object (asObject string→object)', () => {
    const e = buildTraceEntry('', {
      event_type: 'tool_usage',
      output: '{"extra_data":{"tool_name":"Zed","tool_args":"{}"}}',
    });
    expect(e?.label).toBe('Zed'); // parsed object is used
  });
  it('treats a JSON-string output that parses to a non-object as empty', () => {
    const e = buildTraceEntry('', { event_type: 'tool_usage', output: '42' });
    expect(e?.label).toBe('tool'); // 42 is not an object → {}
  });
  it('builds a tool_result from a *_run event', () => {
    const e = buildTraceEntry('', {
      event_type: 'perplexitytool_run',
      output: { tool_name: 'Perplexity', content: 'result text', input: '{"q":"x"}', duration_ms: 1200 },
    });
    expect(e?.kind).toBe('tool_result');
    expect(e?.durationMs).toBe(1200);
  });
  it('derives tool name from event_type when output.tool_name missing', () => {
    const e = buildTraceEntry('', { event_type: 'scrapetool_run', output: {} });
    expect(e?.label).toBe('scrapetool');
  });
});

describe('buildTraceEntry — tool errors', () => {
  it('surfaces tool_error events (e.g. MCP 403) with a warning label', () => {
    const e = buildTraceEntry('', {
      event_type: 'tool_error',
      event_source: 'MCP',
      output: { content: "MCP server 'pz_web_search': HTTP 403 - Forbidden" },
    });
    expect(e?.kind).toBe('event');
    expect(e?.label).toBe("⚠ MCP server 'pz_web_search': HTTP 403 - Forbidden");
    expect(e?.source).toBe('MCP');
    expect(e?.detail).toBeUndefined(); // short message fits in the label
  });
  it('truncates long tool_error messages into the detail', () => {
    const long = `MCP server 'x': ${'e'.repeat(100)}`;
    const e = buildTraceEntry('', { event_type: 'tool_error', output: { content: long } });
    expect(e?.label).toBe(`⚠ ${long.slice(0, 77)}…`);
    expect(e?.detail).toBe(long);
    expect(e?.source).toBeUndefined();
  });
  it('tool_error falls back to output.error, then the message, then a default', () => {
    expect(
      buildTraceEntry('', { event_type: 'tool_error', output: { error: 'connect failed' } })?.label,
    ).toBe('⚠ connect failed');
    expect(
      buildTraceEntry('queue message', { event_type: 'tool_error', output: {} })?.label,
    ).toBe('⚠ queue message');
    expect(buildTraceEntry('', { event_type: 'tool_error', output: {} })?.label).toBe(
      '⚠ Tool error',
    );
  });
});

describe('buildTraceEntry — memory recall', () => {
  it('surfaces retrieved memory context as a Memory pill', () => {
    const e = buildTraceEntry('', {
      event_type: 'memory_retrieval',
      event_source: 'agent',
      output: { content: 'remembered: the latest Swiss news', duration_ms: 7 },
    });
    expect(e?.kind).toBe('tool_result');
    expect(e?.label).toBe('Memory');
    expect(e?.detail).toContain('Swiss news');
  });
  it('reads the real memory duration from trace_metadata (query/retrieval time)', () => {
    // Memory recall's output.duration_ms is a tiny unrelated value; the REAL time
    // is query_time_ms/retrieval_time_ms in trace_metadata — those must win, or
    // long recalls show 0.0s.
    const e = buildTraceEntry('', {
      event_type: 'memory_retrieval',
      output: { content: 'remembered fact', duration_ms: 7 }, // tiny → must NOT win
      trace_metadata: { query_time_ms: 16208.93 },
    });
    expect(e?.durationMs).toBe(16208.93);
    const e2 = buildTraceEntry('', {
      event_type: 'memory_retrieval',
      output: { content: 'remembered fact' },
      trace_metadata: { retrieval_time_ms: 11382 },
    });
    expect(e2?.durationMs).toBe(11382);
  });
  it('prefers output.duration_ms over trace_metadata when both are present', () => {
    const e = buildTraceEntry('', {
      event_type: 'perplexitytool_run',
      output: { tool_name: 'P', content: 'x', duration_ms: 2200 },
      trace_metadata: { query_time_ms: 99999 },
    });
    expect(e?.durationMs).toBe(2200);
  });
  it('surfaces a memory pill with no event_source (source falls back to undefined)', () => {
    const e = buildTraceEntry('', {
      event_type: 'memory_retrieval',
      output: { content: 'remembered fact' },
    });
    expect(e?.label).toBe('Memory');
    expect(e?.source).toBeUndefined();
  });
  it('drops a memory_retrieval that found nothing (no redundant pill)', () => {
    expect(
      buildTraceEntry('', { event_type: 'memory_retrieval_completed', output: { content: 'No relevant memories found' } }),
    ).toBeNull();
    expect(
      buildTraceEntry('', { event_type: 'memory_retrieval', output: {} }),
    ).toBeNull();
  });
});
