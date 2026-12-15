/**
 * Opening a historic builder session: what the page asks the backend for.
 *
 * Shapes and sizes are the ones measured on kasal-test2 (2026-12-15): the
 * session held two message_type='result' rows whose content is a
 * {text, a2ui} envelope with 2,055,719 and 348,575 characters of answer text,
 * and the page asked for /crews 5x, /models/enabled 4x, /groups/my-groups 8x
 * and /tools/enabled 2x. The mock server cuts a previewed envelope the way
 * services/chat/message_preview.py does (answer fields cut, the rest kept).
 */
import { act, renderHook, waitFor } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

interface Call { url: string; params?: Record<string, unknown>; bytes: number }
const server = vi.hoisted(() => ({ calls: [] as Call[] }));

const envelope = (textChars: number, surfaceChars: number) => JSON.stringify({
  text: '## Metric view\n'.padEnd(textChars, 'measure: SUM(x)\n'),
  a2ui: { root: 'r', components: [{ id: 'r', kind: 'Text', text: 'k'.repeat(surfaceChars) }] },
});
const rows = [
  { id: 'r1', session_id: 'hist', user_id: 'u', message_type: 'result', content: envelope(2_055_719, 9_000),
    generation_result: { jobId: 'job-1' }, timestamp: '2026-11-26T08:19:55' },
  { id: 'r2', session_id: 'hist', user_id: 'u', message_type: 'result', content: envelope(348_575, 7_700),
    generation_result: { jobId: 'job-2' }, timestamp: '2026-12-09T16:40:16' },
];

/** The backend's preview_message, for a JSON-object body. */
function preview(row: (typeof rows)[number], chars: number) {
  if (!chars || row.content.length <= chars) return row;
  const parsed = JSON.parse(row.content) as Record<string, unknown>;
  const cut: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(parsed)) {
    if (['text', 'value', 'result', 'output'].includes(key) && typeof value === 'string') cut[key] = value.slice(0, chars);
    else if (JSON.stringify(value).length <= chars) cut[key] = value;
  }
  return { ...row, content: JSON.stringify(cut), content_truncated: true, content_length: row.content.length };
}

const LISTS: Record<string, unknown> = {
  '/crews': Array.from({ length: 40 }, (_, i) => ({ id: `c${i}`, name: `Crew ${i}`, nodes: 'n'.repeat(1900) })),
  '/models/enabled': { models: Array.from({ length: 60 }, (_, i) => ({ key: `m${i}`, name: `model-${i}`, provider: 'databricks', enabled: true, notes: 'x'.repeat(400) })), effort_profiles: { standard: {} }, default_model: 'm0' },
  '/groups/my-groups': [{ id: 'g1', name: 'Team', role: 'admin' }],
  '/tools/enabled': { tools: Array.from({ length: 30 }, (_, i) => ({ id: i, title: `Tool ${i}`, description: 'd'.repeat(450) })), count: 30 },
};

function respond(url: string, params?: Record<string, unknown>) {
  let data: unknown;
  if (url === '/chat-history/sessions/hist/messages') {
    const chars = Number(params?.preview_chars ?? 0);
    data = { messages: rows.map(row => preview(row, chars)), total_messages: rows.length, page: 0, per_page: 100, session_id: 'hist' };
  } else if (url in LISTS) {
    data = LISTS[url];
  } else {
    data = {};
  }
  server.calls.push({ url, params, bytes: JSON.stringify(data).length });
  return { data, status: 200 };
}

vi.mock('../../../shared/api/client', () => {
  const client = { get: vi.fn(async (url: string, cfg?: { params?: Record<string, unknown> }) => respond(url, cfg?.params)), post: vi.fn(), put: vi.fn(), delete: vi.fn(), defaults: {} };
  return { apiClient: client, default: client, config: { apiUrl: '/api/v1' } };
});

import { useChatSession } from './hooks/useChatSession';
import { useChatMessagesStore } from './store/chatMessagesStore';
import { CrewService } from '../../../api/workflow/CrewService';
import { fetchEnabledModelRows } from '../../../api/config/EnabledModelsService';
import { GroupService } from '../../../api/groups/GroupService';
import { ToolService } from '../../../api/tools/ToolService';
import { fetchEnabledTools } from '../../chat/api/tools';

const bytesOf = (prefix: string) => server.calls.filter(c => c.url.startsWith(prefix)).reduce((n, c) => n + c.bytes, 0);
const countOf = (url: string) => server.calls.filter(c => c.url === url).length;

beforeEach(() => {
  server.calls = [];
  useChatMessagesStore.getState().clearAllSessions();
});

describe('opening a historic builder session', () => {
  it('ships previews of the result rows and one read of each list', async () => {
    // Before: the same read without preview_chars (what the page sent until now).
    respond('/chat-history/sessions/hist/messages', {});
    const before = server.calls[0].bytes;
    server.calls = [];

    // Mounting the transcript for the session is what loads it.
    renderHook(() => useChatSession('hist'));
    await waitFor(() => expect(useChatMessagesStore.getState().getMessages('hist')).toHaveLength(2));
    // The page's list reads, as many times as the deployed page made them.
    await act(async () => {
      await Promise.all([
        ...Array.from({ length: 5 }, () => CrewService.getCrews()),
        ...Array.from({ length: 4 }, () => fetchEnabledModelRows()),
        ...Array.from({ length: 8 }, () => GroupService.getInstance().getMyGroups()),
        ToolService.listEnabledTools(), fetchEnabledTools(),
      ]);
    });

    const after = bytesOf('/chat-history/sessions/hist/messages');
    // Measured here: 2,722,127 B before, 62,396 B after (two 20,000-char
    // previews plus their surfaces); the lists 534,013 -> 121,482 B and the
    // requests 20 -> 5. The bounds leave room for the fixture, not for a
    // whole body slipping through.
    expect(before).toBeGreaterThan(2_600_000);
    expect(after).toBeLessThan(80_000);

    const messages = useChatMessagesStore.getState().getMessages('hist');
    expect(messages).toHaveLength(2);
    expect(messages.every(m => m.contentTruncated)).toBe(true);
    // The preview still parses, so the answer and the surface both render.
    for (const m of messages) expect(JSON.parse(m.content).a2ui.root).toBe('r');

    expect(countOf('/chat-history/sessions/hist/messages')).toBe(1);
    expect(countOf('/crews')).toBe(1);
    expect(countOf('/models/enabled')).toBe(1);
    expect(countOf('/groups/my-groups')).toBe(1);
    expect(countOf('/tools/enabled')).toBe(1);
    const listBytes = ['/crews', '/models/enabled', '/groups/my-groups', '/tools/enabled']
      .reduce((n, url) => n + bytesOf(url), 0);
    const listBytesBefore = 5 * JSON.stringify(LISTS['/crews']).length + 4 * JSON.stringify(LISTS['/models/enabled']).length
      + 8 * JSON.stringify(LISTS['/groups/my-groups']).length + 2 * JSON.stringify(LISTS['/tools/enabled']).length;
    expect(listBytes * 3).toBeLessThan(listBytesBefore);
  });
});
