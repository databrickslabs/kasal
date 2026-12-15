import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { keepPending, maxOutboxEntryBytes, pendingCanvases, type CanvasSnapshot, type PendingCanvas } from './builderSessionPersistence';

const user = 'person@example.com';
const group = 'team-a';
const outboxKey = `kasal-session-outbox:${user}:${group}`;

const pendingWith = (name: string): PendingCanvas => ({
  revision: 1,
  state: { id: name, name, chatSessionId: name, group_id: group, viewMode: 'crew', nodes: [], edges: [],
    flowNodes: [], flowEdges: [], isDirty: false, isActive: false, executionJobIds: [],
    createdAt: '2026-12-14T00:00:00.000Z', lastModified: '2026-12-14T00:00:00.000Z' } as unknown as CanvasSnapshot,
});
const oversized = (name: string): PendingCanvas => {
  const value = pendingWith(name);
  value.state.nodes = [{ id: 'big', data: { payload: 'x'.repeat(maxOutboxEntryBytes + 1) } }] as unknown as CanvasSnapshot['nodes'];
  return value;
};

let warn: ReturnType<typeof vi.spyOn>;
beforeEach(() => {
  localStorage.clear();
  warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
});
afterEach(() => {
  vi.restoreAllMocks();
  localStorage.clear();
});

it('stores a normal pending canvas and removes it once acknowledged', () => {
  keepPending(user, group, 'a', pendingWith('a'));
  expect(Object.keys(pendingCanvases(user, group))).toEqual(['a']);
  keepPending(user, group, 'a');
  expect(localStorage.getItem(outboxKey)).toBeNull();
  expect(warn).not.toHaveBeenCalled();
});

it('skips an oversized snapshot with one warning and keeps the other entries', () => {
  keepPending(user, group, 'small', pendingWith('small'));
  keepPending(user, group, 'huge', oversized('huge'));
  keepPending(user, group, 'huge-again', oversized('huge-again'));
  expect(Object.keys(pendingCanvases(user, group))).toEqual(['small']);
  expect(warn).toHaveBeenCalledTimes(1);
});

it('never throws when localStorage rejects the write', async () => {
  // The warn-once flag is module state; a fresh module makes this test independent of the others.
  vi.resetModules();
  const fresh = await import('./builderSessionPersistence');
  vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new DOMException('quota', 'QuotaExceededError'); });
  expect(() => fresh.keepPending(user, group, 'a', pendingWith('a'))).not.toThrow();
  expect(warn).toHaveBeenCalledTimes(1);
});
