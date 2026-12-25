import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { buildMigrationHeaders, runLakebaseMigration } from './lakebaseMigrationStream';

function streamOf(text: string) {
  const bytes = new TextEncoder().encode(text);
  // Split mid-line on purpose: the parser must buffer partial lines.
  const cut = Math.floor(bytes.length / 2);
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(bytes.slice(0, cut));
      controller.enqueue(bytes.slice(cut));
      controller.close();
    },
  });
}

function sse(events: unknown[]): string {
  return events.map((e) => `data: ${JSON.stringify(e)}\n\n`).join('');
}

function makeDeps() {
  const deps = {
    lakebaseConfig: { instance_name: 'kasal-lakebase', endpoint: 'ep.example' },
    setLoading: vi.fn(),
    setError: vi.fn(),
    setSuccess: vi.fn(),
    setLogs: vi.fn(),
    setLogsDialogOpen: vi.fn(),
    reloadConfig: vi.fn(async () => {}),
    reloadDatabaseInfo: vi.fn(async () => {}),
  };
  return deps;
}

function respondWith(body: ReadableStream<Uint8Array> | null, ok = true) {
  return vi.fn(async () => ({ ok, statusText: ok ? 'OK' : 'Bad Request', body }));
}

describe('buildMigrationHeaders', () => {
  it('always sends JSON and adds the token and group only when present', () => {
    expect(buildMigrationHeaders(null, null)).toEqual({ 'Content-Type': 'application/json' });
    expect(buildMigrationHeaders('tok', 'grp')).toEqual({
      'Content-Type': 'application/json',
      Authorization: 'Bearer tok',
      group_id: 'grp',
    });
  });
});

let deps: ReturnType<typeof makeDeps>;

beforeEach(() => {
  deps = makeDeps();
  vi.stubGlobal('fetch', vi.fn());
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('runLakebaseMigration: progress and summary', () => {
  it('opens the logs, streams progress into them, then reports the summary and reloads', async () => {
    const events = [
      { type: 'start', message: 'Starting' },
      { type: 'table_start', progress: 1, total: 2, message: 'users' },
      { type: 'table_error', message: 'orders failed' },
      { type: 'complete', message: 'All done' },
      { type: 'result', success: true, total_tables: 2, total_rows: 1234, duration: 3.456 },
    ];
    vi.stubGlobal('fetch', respondWith(streamOf(sse(events))));

    await runLakebaseMigration(deps, true, true);

    expect(deps.setLogsDialogOpen).toHaveBeenCalledWith(true);
    const lastLogs = deps.setLogs.mock.calls.at(-1)?.[0];
    expect(lastLogs).toEqual([
      'Starting',
      '[1/2] users',
      '[?/?] orders failed',
      '',
      'All done',
      '',
      '📊 Migration Summary:',
      '  • Tables migrated: 2',
      `  • Total rows: ${(1234).toLocaleString()}`,
      '  • Duration: 3.46 seconds',
    ]);
    expect(deps.setSuccess).toHaveBeenLastCalledWith(`Migration complete — 2 tables, ${(1234).toLocaleString()} rows in 3.5s`);
    expect(deps.reloadConfig).toHaveBeenCalledOnce();
    expect(deps.reloadDatabaseInfo).toHaveBeenCalledOnce();
    expect(deps.setLoading).toHaveBeenLastCalledWith(false);
  });
});

describe('runLakebaseMigration: request body', () => {
  it('posts the instance, endpoint and flags to the stream endpoint', async () => {
    const fetchMock = respondWith(streamOf(sse([])));
    vi.stubGlobal('fetch', fetchMock);

    await runLakebaseMigration(deps, false, true);

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url.endsWith('/database-management/lakebase/migrate/stream')).toBe(true);
    expect(JSON.parse(init.body as string)).toEqual({
      instance_name: 'kasal-lakebase',
      endpoint: 'ep.example',
      recreate_schema: false,
      migrate_data: true,
    });
  });
});

describe('runLakebaseMigration: fatal error stops the stream', () => {
  it('stops at a fatal error event and does not reload', async () => {
    vi.stubGlobal('fetch', respondWith(streamOf(sse([
      { type: 'error', message: 'fatal here' },
      { type: 'result', success: true, total_tables: 1, total_rows: 1, duration: 1 },
    ]))));

    await runLakebaseMigration(deps, true, true);

    expect(deps.setError).toHaveBeenCalledWith('fatal here');
    expect(deps.setSuccess).not.toHaveBeenCalledWith(expect.stringContaining('Migration complete'));
    expect(deps.reloadConfig).not.toHaveBeenCalled();
    expect(deps.setLoading).toHaveBeenLastCalledWith(false);
  });
});

describe('runLakebaseMigration: failed migration result', () => {
  it('reports a failed migration with its failed tables', async () => {
    vi.stubGlobal('fetch', respondWith(streamOf(sse([
      { type: 'result', success: false, total_tables: 3, total_rows: 0, duration: 1,
        failed_tables_details: [{ table: 't', error_type: 'E', error_message: 'm' }] },
    ]))));

    await runLakebaseMigration(deps, true, true);

    expect(deps.setLogs.mock.calls.at(-1)?.[0]).toEqual([
      '',
      '📊 Migration Summary:',
      '  • Tables migrated: 3',
      '  • Total rows: 0',
      '  • Duration: 1.00 seconds',
      '',
      '⚠️ Failed tables:',
      '  • t: E - m',
    ]);
    expect(deps.setError).toHaveBeenLastCalledWith('Migration failed — 1 table(s) failed. Lakebase disabled, using SQLite.');
    expect(deps.reloadConfig).toHaveBeenCalledOnce();
  });
});

describe('runLakebaseMigration: malformed event is skipped', () => {
  it('logs a malformed event and keeps streaming', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {});
    vi.stubGlobal('fetch', respondWith(streamOf(
      'data: {not json\n\n' + sse([{ type: 'complete', message: 'after' }]),
    )));

    await runLakebaseMigration(deps, true, true);

    expect(consoleError).toHaveBeenCalledWith('Failed to parse SSE event:', 'data: {not json', expect.anything());
    expect(deps.setLogs.mock.calls.at(-1)?.[0]).toEqual(['', 'after']);
    expect(deps.reloadConfig).toHaveBeenCalledOnce();
    consoleError.mockRestore();
  });
});

describe('runLakebaseMigration: response not ok', () => {
  it('shows the status text when the response is not ok', async () => {
    vi.stubGlobal('fetch', respondWith(null, false));

    await runLakebaseMigration(deps, true, true);

    expect(deps.setError).toHaveBeenLastCalledWith('Migration failed: Bad Request');
    expect(deps.reloadConfig).not.toHaveBeenCalled();
    expect(deps.setLoading).toHaveBeenLastCalledWith(false);
  });
});

describe('runLakebaseMigration: request rejects', () => {
  it('reports a rejected request with its message', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => { throw new Error('offline'); }));

    await runLakebaseMigration(deps, true, true);

    expect(deps.setError).toHaveBeenLastCalledWith('offline');
  });
});
