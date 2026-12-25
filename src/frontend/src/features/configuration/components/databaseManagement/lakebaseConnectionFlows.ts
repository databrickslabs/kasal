import { apiClient } from '../../../../shared/api/client';
import type { LakebaseConfig } from '../../../../types/config/database';
import { apiErrorMessage, isErrorWithResponse } from '../apiErrorMessage';
import { mapInstanceStatus } from './databaseManagementModel';
import type { LakebaseBackendChoice, LakebaseInstance } from './databaseManagementTypes';

export interface InstanceStatusSinks {
  setCheckingInstance: (checking: boolean) => void;
  setLakebaseConfig: (config: Partial<LakebaseConfig>) => void;
}

export interface SaveConfigSinks {
  setLoading: (loading: boolean) => void;
  setError: (message: string | null) => void;
  setSuccess: (message: string | null) => void;
  setLakebaseConfig: (config: Partial<LakebaseConfig>) => void;
}

export interface LoadConfigSinks extends InstanceStatusSinks {
  setLakebaseBackend: (backend: LakebaseBackendChoice) => void;
  setConfigLoaded: (loaded: boolean) => void;
  checkInstance: (instanceName: string) => Promise<void>;
}

export interface DisableSinks extends SaveConfigSinks {
  setLakebaseBackend: (backend: LakebaseBackendChoice) => void;
  reloadDatabaseInfo: () => Promise<void>;
}

/** Reads the instance state and stores its mapped status. A 404 means it does not exist. */
export async function fetchInstanceStatus(instanceName: string, sinks: InstanceStatusSinks): Promise<void> {
  try {
    sinks.setCheckingInstance(true);
    const response = await apiClient.get<LakebaseInstance>(`/database-management/lakebase/instance/${instanceName}`);

    // Map Databricks instance states to our status types
    sinks.setLakebaseConfig({
      instance_status: mapInstanceStatus(response.data.state?.toUpperCase(), response.data.read_write_dns),
      endpoint: response.data.read_write_dns,
      created_at: response.data.created_at
    });
  } catch (err: unknown) {
    if (isErrorWithResponse(err) && err.response?.status === 404) {
      sinks.setLakebaseConfig({ instance_status: 'NOT_CREATED' });
    } else {
      console.error('Failed to check Lakebase instance:', err);
    }
  } finally {
    sinks.setCheckingInstance(false);
  }
}

function logConfigLoadFailure(err: unknown): void {
  // Config not found is OK - it means Lakebase hasn't been set up yet
  if (!isErrorWithResponse(err) || err.response?.status !== 404) {
    console.error('Failed to load Lakebase configuration:', err);
  }
}

/** Loads the stored Lakebase config, selects the backend, and checks the instance when one is enabled. */
export async function loadConfigFlow(sinks: LoadConfigSinks): Promise<void> {
  try {
    sinks.setCheckingInstance(true);
    const response = await apiClient.get<LakebaseConfig>('/database-management/lakebase/config');

    if (response.data) {
      sinks.setLakebaseConfig(response.data);
      sinks.setLakebaseBackend(response.data.enabled ? 'lakebase' : 'disabled');

      // If config has instance name and is enabled, check instance status
      if (response.data.enabled && response.data.instance_name && !response.data.installation_managed) {
        await sinks.checkInstance(response.data.instance_name);
      }
    }
  } catch (err: unknown) {
    logConfigLoadFailure(err);
  } finally {
    sinks.setCheckingInstance(false);
    sinks.setConfigLoaded(true);
  }
}

/** Saves the Lakebase config with the given enabled flag. */
export async function saveConfigFlow(
  lakebaseConfig: LakebaseConfig,
  enabled: boolean,
  sinks: SaveConfigSinks,
): Promise<void> {
  try {
    sinks.setLoading(true);
    sinks.setError(null);

    const configToSave = {
      ...lakebaseConfig,
      enabled
    };

    const response = await apiClient.post<LakebaseConfig>('/database-management/lakebase/config', configToSave);
    sinks.setLakebaseConfig(response.data);
    sinks.setSuccess('Lakebase configuration saved successfully!');
  } catch (err: unknown) {
    const errorMessage = apiErrorMessage(err, 'Failed to save Lakebase configuration');
    sinks.setError(errorMessage);
  } finally {
    sinks.setLoading(false);
  }
}

/** Persists `enabled: false`. On failure the UI is reverted to Lakebase. */
export async function disableLakebaseFlow(lakebaseConfig: LakebaseConfig, sinks: DisableSinks): Promise<void> {
  try {
    sinks.setLoading(true);
    sinks.setError(null);

    const configToSave = {
      ...lakebaseConfig,
      enabled: false
    };

    await apiClient.post<LakebaseConfig>('/database-management/lakebase/config', configToSave);
    sinks.setSuccess('Lakebase disabled. All sessions switched back to SQLite/PostgreSQL.');
    // Reload database info to reflect the backend change in the General tab
    await sinks.reloadDatabaseInfo();
  } catch (err: unknown) {
    const errorMessage = apiErrorMessage(err, 'Failed to disable Lakebase');
    sinks.setError(errorMessage);
    // Revert the UI state on error
    sinks.setLakebaseBackend('lakebase');
    sinks.setLakebaseConfig({ enabled: true });
  } finally {
    sinks.setLoading(false);
  }
}
