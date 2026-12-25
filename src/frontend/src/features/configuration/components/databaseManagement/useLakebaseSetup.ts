import { apiClient } from '../../../../shared/api/client';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { LakebaseConfig } from '../../../../types/config/database';
import { apiErrorMessage } from '../apiErrorMessage';
import {
  connectionTestFailureMessage,
  enableFailureMessage,
  type MigrationOption,
} from './databaseManagementModel';
import { runLakebaseMigration } from './lakebaseMigrationStream';
import type { LakebaseConnection } from './useLakebaseConnection';
import type { useMigrationLogs } from './useMigrationLogs';

type MigrationLogs = ReturnType<typeof useMigrationLogs>;

/** Everything the connect flows read or call, gathered by the hook. */
interface SetupContext {
  lakebaseConfig: LakebaseConfig;
  migrationOption: MigrationOption;
  setLoading: (loading: boolean) => void;
  setError: (message: string | null) => void;
  setSuccess: (message: string | null) => void;
  setSchemaExists: (exists: boolean) => void;
  checkInstance: LakebaseConnection['checkInstance'];
  saveConfig: LakebaseConnection['saveConfig'];
  reloadConfig: () => Promise<void>;
  reloadDatabaseInfo: () => Promise<void>;
  migrate: (recreateSchema: boolean, migrateData: boolean) => Promise<void>;
}

/** Banner for a reconcile of an existing schema, per what the server reports. */
function reportSchemaReconcile(
  ctx: SetupContext,
  reconcile: string | undefined,
  expandSchema: boolean,
  tableCount: number,
): void {
  if (!expandSchema) {
    ctx.setSuccess(`Connected to Lakebase. Using existing schema with ${tableCount} table(s). No tables or columns were created — choose "Use & Expand" if this instance is missing any.`);
  } else if (reconcile === 'reconciled') {
    ctx.setSuccess('Connected to Lakebase. Existing schema expanded (missing tables/columns created); existing data preserved.');
  } else {
    // partial | skipped — connected, but the schema is NOT known to match the
    // models. Say so here rather than let it surface later as a 500.
    ctx.setError(`Connected to Lakebase, but the schema could not be fully reconciled (${reconcile ?? 'unknown'}). Some tables or columns may be missing — check the app logs. Features that use them will fail until this is resolved.`);
  }
}

/**
 * "Use" and "Use & Expand": attach to the existing schema. `success` only means
 * the config was saved; the reconcile reports itself separately.
 */
async function connectUsingExistingSchema(ctx: SetupContext, tableCount: number): Promise<void> {
  const expandSchema = ctx.migrationOption === 'use_expand';
  const { lakebaseConfig } = ctx;
  const response = await apiClient.post('/database-management/lakebase/enable', {
    instance_name: lakebaseConfig.instance_name,
    endpoint: lakebaseConfig.endpoint,
    expand_schema: expandSchema
  });
  if (!response.data.success) {
    // Preflight gate blocked the connect — surface why.
    ctx.setError(enableFailureMessage(response.data));
    return;
  }
  reportSchemaReconcile(ctx, response.data.schema_reconcile, expandSchema, tableCount);
  // Refresh config and info in background — don't block the button
  ctx.reloadConfig().catch(() => {});
  ctx.reloadDatabaseInfo().catch(() => {});
}

/**
 * The connect button. Checks the instance, tests the connection, saves the
 * config, then either attaches to the existing schema or runs the migration.
 */
async function connectToInstance(ctx: SetupContext): Promise<void> {
  const { lakebaseConfig } = ctx;
  try {
    ctx.setLoading(true);
    ctx.setError(null);

    // First check if the instance exists
    await ctx.checkInstance(lakebaseConfig.instance_name);

    // Test connection and get schema/migration status
    const testResponse = await apiClient.get(`/database-management/lakebase/test/${lakebaseConfig.instance_name}`);

    // Check if the connection test itself failed
    if (!testResponse.data.success) {
      ctx.setError(connectionTestFailureMessage(testResponse.data));
      return;
    }

    // Save the configuration
    await ctx.saveConfig();

    ctx.setSchemaExists(testResponse.data.has_kasal_schema);

    if (ctx.migrationOption === 'use' || ctx.migrationOption === 'use_expand') {
      await connectUsingExistingSchema(ctx, testResponse.data.table_count);
      return;
    }

    // recreate and schema_only both drop the schema; they differ only in
    // whether data is copied across.
    const migrateData = ctx.migrationOption === 'recreate';
    ctx.setSuccess(`Connected successfully! Starting ${migrateData ? 'schema & data migration' : 'fresh schema creation'}...`);
    await ctx.migrate(true, migrateData);
  } catch (err: unknown) {
    const errorMessage = apiErrorMessage(err, 'Failed to connect to instance. Please verify the instance name and ensure it is running.');
    ctx.setError(errorMessage);
  } finally {
    ctx.setLoading(false);
  }
}

/** The migration dialog's "Use Existing Schema" action. */
async function enableExistingFromDialog(ctx: SetupContext): Promise<void> {
  const { lakebaseConfig } = ctx;
  try {
    ctx.setLoading(true);
    const response = await apiClient.post('/database-management/lakebase/enable', {
      instance_name: lakebaseConfig.instance_name,
      endpoint: lakebaseConfig.endpoint
    });
    if (response.data.success) {
      ctx.setSuccess('Connected to Lakebase. Using existing schema.');
      await ctx.reloadConfig();
      await ctx.reloadDatabaseInfo();
    } else {
      // Preflight gate blocked the connect — surface why.
      ctx.setError(enableFailureMessage(response.data));
    }
  } catch (err: unknown) {
    const errorMessage = apiErrorMessage(err, 'Failed to enable Lakebase');
    ctx.setError(errorMessage);
  } finally {
    ctx.setLoading(false);
  }
}

/**
 * Connect, migration and enable actions for the Lakebase setup form and the
 * migration options dialog.
 */
export function useLakebaseSetup(input: {
  connection: LakebaseConnection;
  logs: MigrationLogs;
  reloadDatabaseInfo: () => Promise<void>;
}) {
  const { connection, logs, reloadDatabaseInfo } = input;
  const {
    lakebaseConfig,
    migrationOption,
    setLoading,
    setError,
    setSuccess,
    setSchemaExists,
    setShowMigrationDialog,
  } = useDatabaseStore();

  const ctx: SetupContext = {
    lakebaseConfig,
    migrationOption,
    setLoading,
    setError,
    setSuccess,
    setSchemaExists,
    checkInstance: connection.checkInstance,
    saveConfig: connection.saveConfig,
    reloadConfig: connection.loadConfig,
    reloadDatabaseInfo,
    migrate: (recreateSchema, migrateData) => runLakebaseMigration({
      lakebaseConfig,
      setLoading,
      setError,
      setSuccess,
      setLogs: logs.setLogs,
      setLogsDialogOpen: logs.setDialogOpen,
      reloadConfig: connection.loadConfig,
      reloadDatabaseInfo,
    }, recreateSchema, migrateData),
  };

  return {
    connect: () => connectToInstance(ctx),
    migrate: ctx.migrate,
    /** Migration dialog actions close the dialog first, then run. */
    migrateFromDialog: async (recreateSchema: boolean, migrateData: boolean) => {
      setShowMigrationDialog(false);
      await ctx.migrate(recreateSchema, migrateData);
    },
    useExistingFromDialog: async () => {
      setShowMigrationDialog(false);
      await enableExistingFromDialog(ctx);
    },
  };
}

export type LakebaseSetup = ReturnType<typeof useLakebaseSetup>;
