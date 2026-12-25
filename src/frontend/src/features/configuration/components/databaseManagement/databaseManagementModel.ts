import type { LakebaseConfig } from '../../../../types/config/database';

export type InstanceStatus = LakebaseConfig['instance_status'];
export type InstanceChipColor = 'success' | 'warning' | 'error' | 'default';
export type MigrationOption = 'recreate' | 'use' | 'schema_only' | 'use_expand';

/** The enable endpoint's response data, as far as the connect flows read it. */
export interface EnableResponseData {
  success?: boolean;
  message?: string;
  preflight?: { remediation?: { summary?: string } } | null;
}

const INSTANCE_STATUS_BY_STATE = new Map<string, InstanceStatus>([
  ['READY', 'READY'],
  ['AVAILABLE', 'READY'],
  ['RUNNING', 'READY'],
  ['STOPPED', 'STOPPED'],
  ['STOPPING', 'STOPPED'],
  ['CREATING', 'CREATING'],
  ['STARTING', 'CREATING'],
  ['ERROR', 'ERROR'],
  ['FAILED', 'ERROR'],
  ['NOT_FOUND', 'NOT_FOUND'],
]);

const INSTANCE_CHIP_COLOR_BY_STATE = new Map<string, InstanceChipColor>([
  ['READY', 'success'],
  ['AVAILABLE', 'success'],
  ['RUNNING', 'success'],
  ['STOPPED', 'warning'],
  ['STOPPING', 'warning'],
  ['ERROR', 'error'],
  ['FAILED', 'error'],
]);

export function formatDate(dateStr: string): string {
  return new Date(dateStr).toLocaleString();
}

export function formatSize(mb: number): string {
  if (mb < 1) return `${(mb * 1024).toFixed(2)} KB`;
  if (mb > 1024) return `${(mb / 1024).toFixed(2)} GB`;
  return `${mb.toFixed(2)} MB`;
}

/**
 * Maps a Databricks instance state (already upper-cased by the caller) to the
 * status the UI shows. Unknown states fall back to READY when the instance has
 * an endpoint, STOPPED otherwise.
 */
export function mapInstanceStatus(
  state: string | undefined,
  readWriteDns: string | null | undefined,
): InstanceStatus {
  const mapped = state ? INSTANCE_STATUS_BY_STATE.get(state) : undefined;
  if (mapped) return mapped;
  return readWriteDns ? 'READY' : 'STOPPED';
}

/** Chip colour for an instance state in the instance picker. */
export function instanceChipColor(state: string | null): InstanceChipColor {
  return (state ? INSTANCE_CHIP_COLOR_BY_STATE.get(state) : undefined) ?? 'default';
}

/** Default cutoff for housekeeping: 30 days before `now`, as YYYY-MM-DD. */
export function defaultHousekeepingCutoff(now: Date = new Date()): string {
  const d = new Date(now);
  d.setDate(d.getDate() - 30);
  return d.toISOString().split('T')[0];
}

export function connectButtonLabel(option: MigrationOption): string {
  if (option === 'use') return 'Connect';
  if (option === 'use_expand') return 'Connect & Expand Schema';
  if (option === 'schema_only') return 'Connect & Create Schema';
  return 'Connect & Migrate';
}

/** Remediation shown when the server reports the SP lacks the postgres scope. */
export function missingDatabaseResourceMessage(clientId: string): string {
  return (
    `The service principal's OAuth token is missing the "postgres" scope.\n\n` +
    `Step 1: In your Databricks App settings, add a Database resource pointing to your Lakebase instance.\n\n` +
    `Step 2: Create a PostgreSQL role for the service principal:\n` +
    `  CREATE ROLE \`${clientId}\` LOGIN;\n` +
    `  GRANT ALL ON SCHEMA public TO \`${clientId}\`;\n\n` +
    `After completing these steps, click Connect again.`
  );
}

/** The connection-test response fields the connect flow reads. */
export interface ConnectionTestData {
  error_code?: string;
  client_id?: string;
  error?: string;
}

/** Error text for a connection test the server reported as failed. */
export function connectionTestFailureMessage(data: ConnectionTestData): string {
  if (data.error_code === 'MISSING_DATABASE_RESOURCE') {
    return missingDatabaseResourceMessage(data.client_id || '<your-service-principal-client-id>');
  }
  return `Connection test failed: ${data.error || 'Unknown error'}. Verify the instance is running and accessible.`;
}

/** Message for an enable call the server answered without success. */
export function enableFailureMessage(data: EnableResponseData): string {
  return (
    data.preflight?.remediation?.summary ||
    data.message ||
    'Lakebase did not connect: preflight diagnostics did not pass. Run diagnostics for details.'
  );
}
