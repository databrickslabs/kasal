import { DatabricksService } from '../../../../api/databricks/DatabricksService';
import type { Run } from '../../../../types/execution/run';

export interface DatabricksVolumeInfo {
  path: string;
  workspaceUrl?: string;
}

type DatabricksConfig = NonNullable<Awaited<ReturnType<DatabricksService['getDatabricksConfig']>>>;

/**
 * Finds the Databricks volume a run writes to, from the task YAML callback
 * config first and the global Databricks config second. Resolves to null when
 * the run has no volume configured.
 */
export async function detectDatabricksVolume(run: Run | undefined): Promise<DatabricksVolumeInfo | null> {
  try {
    // Check if we have run information with task configuration
    if (!run) {
      console.log('No run information available');
      return null;
    }

    const databricksService = DatabricksService.getInstance();
    const globalConfig = await databricksService.getDatabricksConfig();

    if (!globalConfig) {
      console.log('No Databricks configuration found');
      return null;
    }

    const workspaceUrl = await fetchWorkspaceUrl(databricksService);
    const volumePath = resolveVolumePath(run, globalConfig);

    if (!volumePath) {
      console.log('No volume configuration detected');
      return null;
    }

    // Format: /Volumes/catalog/schema/volume/execution_name/[date]/files...
    const executionName = run.run_name || run.job_id || 'unknown';
    const info: DatabricksVolumeInfo = {
      path: `/Volumes/${volumePath.replace(/\./g, '/')}/${executionName}`,
      workspaceUrl,
    };
    console.log('Databricks volume detected:', {
      path: info.path,
      workspaceUrl: info.workspaceUrl
    });
    return info;
  } catch (error) {
    console.error('Error checking for Databricks volume info:', error);
    return null;
  }
}

// Fetch workspace URL from backend environment
async function fetchWorkspaceUrl(service: DatabricksService): Promise<string | undefined> {
  try {
    const envInfo = await service.getDatabricksEnvironment();
    return envInfo.databricks_host || undefined;
  } catch (error) {
    console.error('Error fetching Databricks environment:', error);
    return undefined;
  }
}

function resolveVolumePath(run: Run, globalConfig: DatabricksConfig): string | null {
  const fromTasks = run.tasks_yaml ? volumeFromTasksYaml(run.tasks_yaml, globalConfig) : null;
  if (fromTasks) return fromTasks;
  // If no task-level config, check global configuration
  if (globalConfig.volume_enabled && globalConfig.volume_path) {
    return globalConfig.volume_path;
  }
  return null;
}

// Look for a DatabricksVolumeCallback in the tasks YAML and its volume_path
function volumeFromTasksYaml(tasksContent: string, globalConfig: DatabricksConfig): string | null {
  try {
    // Pattern to find callback_config with DatabricksVolumeCallback
    const callbackPattern = /callback_config:\s*["']?DatabricksVolumeCallback/;
    if (!callbackPattern.test(tasksContent)) return null;

    // Extract volume path from callback config if specified
    const pathMatch = /volume_path:\s*["']?([^"'\n]+)["']?/.exec(tasksContent);
    if (pathMatch && pathMatch[1]) return pathMatch[1];

    // Use global config if no specific path in task
    if (globalConfig.volume_enabled && globalConfig.volume_path) {
      return globalConfig.volume_path;
    }
    return null;
  } catch (error) {
    console.error('Error parsing tasks configuration:', error);
    return null;
  }
}

/** Opens the volume's catalog-explorer page in a new tab. */
export function openDatabricksVolume(info: DatabricksVolumeInfo): void {
  const { workspaceUrl } = info;
  if (!workspaceUrl) {
    // If no workspace URL, show alert
    alert('Unable to retrieve Databricks workspace URL. Please ensure Databricks is properly configured.');
    return;
  }
  // Format: https://<workspace>/explore/data/volumes/<catalog>/<schema>/<volume>
  const pathParts = info.path.replace('/Volumes/', '').split('/');
  if (pathParts.length < 3) {
    // Fallback to workspace URL if path parsing fails
    window.open(workspaceUrl, '_blank');
    return;
  }
  const [catalog, schema, volume] = pathParts;
  // Remove trailing slash from workspace URL if present
  const baseUrl = workspaceUrl.replace(/\/$/, '');
  // Construct the URL to the volume in Databricks catalog
  window.open(`${baseUrl}/explore/data/volumes/${catalog}/${schema}/${volume}`, '_blank');
}
