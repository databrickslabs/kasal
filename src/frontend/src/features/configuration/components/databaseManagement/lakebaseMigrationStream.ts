import { config } from '../../../../shared/api/client';
import { getTabGroupId } from '../../../../shared/api/tabGroup';
import type { LakebaseConfig } from '../../../../types/config/database';
import type { FailedTableDetail } from './databaseManagementTypes';

/** One server-sent event from the Lakebase migration stream. */
export interface MigrationEvent {
  type: string;
  message: string;
  progress?: number;
  total?: number;
  success: boolean;
  total_tables: number;
  total_rows: number;
  duration: number;
  failed_tables_details?: FailedTableDetail[];
}

export interface MigrationSinks {
  setLogs: (logs: string[]) => void;
  setSuccess: (message: string | null) => void;
  setError: (message: string | null) => void;
  setLoading: (loading: boolean) => void;
}

export interface MigrationDeps extends MigrationSinks {
  setLogsDialogOpen: (open: boolean) => void;
  lakebaseConfig: Pick<LakebaseConfig, 'instance_name' | 'endpoint'>;
  reloadConfig: () => Promise<void>;
  reloadDatabaseInfo: () => Promise<void>;
}

/** Request headers for the stream: JSON, the bearer token and this tab's group. */
export function buildMigrationHeaders(token: string | null, groupId: string | null): Record<string, string> {
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
  };
  if (token) {
    headers['Authorization'] = `Bearer ${token}`;
  }
  if (groupId) headers['group_id'] = groupId;
  return headers;
}

function appendLogLine(allLogs: string[], sinks: MigrationSinks, line: string): boolean {
  allLogs.push(line);
  sinks.setLogs([...allLogs]);
  return true;
}

/** Summary lines for a 'result' event, pushed one at a time (a malformed event throws mid-way). */
function pushResultSummary(allLogs: string[], event: MigrationEvent): void {
  allLogs.push('');
  allLogs.push('📊 Migration Summary:');
  allLogs.push(`  • Tables migrated: ${event.total_tables}`);
  allLogs.push(`  • Total rows: ${event.total_rows.toLocaleString()}`);
  allLogs.push(`  • Duration: ${event.duration.toFixed(2)} seconds`);

  if (!event.success && (event.failed_tables_details?.length ?? 0) > 0) {
    allLogs.push('');
    allLogs.push('⚠️ Failed tables:');
    event.failed_tables_details?.forEach((failed: FailedTableDetail) => {
      allLogs.push(`  • ${failed.table}: ${failed.error_type} - ${failed.error_message}`);
    });
  }
}

function applyResultEvent(event: MigrationEvent, allLogs: string[], sinks: MigrationSinks): boolean {
  pushResultSummary(allLogs, event);
  sinks.setLogs([...allLogs]);

  // Show final summary in the appropriate banner
  if (event.success) {
    sinks.setSuccess(`Migration complete — ${event.total_tables} tables, ${event.total_rows.toLocaleString()} rows in ${event.duration.toFixed(1)}s`);
  } else {
    sinks.setError(`Migration failed — ${event.failed_tables_details?.length || 0} table(s) failed. Lakebase disabled, using SQLite.`);
  }
  return true;
}

/**
 * Applies one event to the logs and banners. Progress goes to the logs dialog
 * only; the success banner gets one final message. Returns false when the
 * stream must stop (a fatal 'error' event).
 */
function applyMigrationEvent(event: MigrationEvent, allLogs: string[], sinks: MigrationSinks): boolean {
  switch (event.type) {
    case 'start':
    case 'info':
    case 'progress':
    case 'success':
    case 'warning':
      return appendLogLine(allLogs, sinks, event.message);

    case 'table_start':
    case 'table_complete':
      return appendLogLine(allLogs, sinks, `[${event.progress}/${event.total}] ${event.message}`);

    case 'table_error':
      return appendLogLine(allLogs, sinks, `[${event.progress || '?'}/${event.total || '?'}] ${event.message}`);

    case 'complete':
      allLogs.push('');
      allLogs.push(event.message);
      sinks.setLogs([...allLogs]);
      return true;

    case 'result':
      return applyResultEvent(event, allLogs, sinks);

    case 'error':
      sinks.setError(event.message);
      sinks.setLoading(false);
      return false;

    default:
      return true;
  }
}

/** Parses one `data: ` line and applies it. A parse or apply failure is logged and skipped. */
function handleSseLine(line: string, allLogs: string[], sinks: MigrationSinks): boolean {
  try {
    const event: MigrationEvent = JSON.parse(line.substring(6));
    return applyMigrationEvent(event, allLogs, sinks);
  } catch (parseError) {
    console.error('Failed to parse SSE event:', line, parseError);
    return true;
  }
}

/** Reads the stream to the end. Resolves false if a fatal event stopped it early. */
async function consumeMigrationStream(
  reader: ReadableStreamDefaultReader<Uint8Array> | undefined,
  sinks: MigrationSinks,
): Promise<boolean> {
  if (!reader) return true;
  const decoder = new TextDecoder();
  let buffer = '';
  const allLogs: string[] = [];

  for (;;) {
    const { done, value } = await reader.read();
    if (done) return true;

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split('\n');
    buffer = lines.pop() || '';

    for (const line of lines) {
      if (line.startsWith('data: ') && !handleSseLine(line, allLogs, sinks)) return false;
    }
  }
}

/**
 * Runs the Lakebase migration stream and, when it completes, refreshes the
 * config and database info so the screen reflects the backend switch.
 */
export async function runLakebaseMigration(
  deps: MigrationDeps,
  recreateSchema: boolean,
  migrateData: boolean,
): Promise<void> {
  const { lakebaseConfig, setLoading, setError, setSuccess, setLogs, setLogsDialogOpen } = deps;
  try {
    setLoading(true);
    setError(null);
    setSuccess(''); // Clear previous success messages
    setLogs([]); // Clear previous logs
    setLogsDialogOpen(true); // Open logs dialog

    // Use streaming endpoint with backend URL from config
    const response = await fetch(`${config.apiUrl}/database-management/lakebase/migrate/stream`, {
      method: 'POST',
      headers: buildMigrationHeaders(localStorage.getItem('token'), getTabGroupId()),
      body: JSON.stringify({
        instance_name: lakebaseConfig.instance_name,
        endpoint: lakebaseConfig.endpoint,
        recreate_schema: recreateSchema,
        migrate_data: migrateData
      })
    });

    if (!response.ok) {
      throw new Error(`Migration failed: ${response.statusText}`);
    }

    const completed = await consumeMigrationStream(response.body?.getReader(), deps);
    if (!completed) return;

    // Refresh config and database info to reflect the backend switch
    await deps.reloadConfig();
    await deps.reloadDatabaseInfo();
  } catch (err: unknown) {
    const errorMessage = err instanceof Error ? err.message : 'Failed to start migration';
    setError(errorMessage);
  } finally {
    setLoading(false);
  }
}
