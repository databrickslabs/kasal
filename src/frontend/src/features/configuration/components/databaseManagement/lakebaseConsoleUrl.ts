import { apiClient } from '../../../../shared/api/client';

function hostFallbackUrl(instanceName: string): string | null {
  if (!window.location.hostname.includes('databricks')) return null;
  // Without org ID, the URL might not work, but it's better than nothing
  return `https://${window.location.hostname}/compute/database-instances/${instanceName}`;
}

/**
 * URL of the Lakebase instance in the Databricks console. Falls back to the
 * current host when running inside Databricks, else '#'.
 */
export async function getViewInDatabricksUrl(instanceName: string): Promise<string> {
  try {
    // Get workspace info from the new endpoint
    const response = await apiClient.get('/database-management/lakebase/workspace-info');

    if (response.data.success) {
      const { workspace_url, organization_id } = response.data;

      // Construct the URL for database instances with organization ID
      // Format: https://{workspace}/compute/database-instances/{instance_name}?o={org_id}
      return `${workspace_url}/compute/database-instances/${instanceName}?o=${organization_id}`;
    }

    return hostFallbackUrl(instanceName) ?? '#';
  } catch (err) {
    console.error('Failed to get Databricks workspace URL:', err);
    return hostFallbackUrl(instanceName) ?? '#';
  }
}

export async function openLakebaseInDatabricks(instanceName: string): Promise<void> {
  const url = await getViewInDatabricksUrl(instanceName);
  window.open(url, '_blank');
}
