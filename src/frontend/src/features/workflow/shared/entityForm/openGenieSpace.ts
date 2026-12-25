/**
 * Opening a selected Genie space in Databricks, shared by the agent and task forms.
 */
import type React from 'react';
import { DatabricksService } from '../../../../api/databricks/DatabricksService';
import type { GenieSpace } from './toolConfigModel';

/** The Genie room's monitoring page: https://{workspace}/genie/rooms/{space_id}/monitoring */
export const genieRoomUrl = (workspaceUrlSource: string, spaceId: string): string => {
  // Ensure the URL has https:// and remove trailing slash if present
  const workspaceUrl = workspaceUrlSource.startsWith('https://')
    ? workspaceUrlSource
    : `https://${workspaceUrlSource}`;
  // Remove trailing slash to avoid double slashes
  return `${workspaceUrl.replace(/\/$/, '')}/genie/rooms/${spaceId}/monitoring`;
};

/**
 * Opens the space in a new tab. `preferredWorkspaceUrl`, when set, wins over the
 * workspace URL in the Databricks configuration.
 */
export const openGenieSpaceInDatabricks = async (spaceId: string, preferredWorkspaceUrl?: string): Promise<void> => {
  try {
    console.log('Fetching Databricks configuration...');
    const databricksService = DatabricksService.getInstance();
    const config = await databricksService.getDatabricksConfig();
    console.log('Databricks config:', config);

    const workspaceUrlSource = preferredWorkspaceUrl || config?.workspace_url;
    if (workspaceUrlSource) {
      const genieUrl = genieRoomUrl(workspaceUrlSource, spaceId);
      console.log('Opening Genie URL:', genieUrl);
      // Open in new tab
      window.open(genieUrl, '_blank', 'noopener,noreferrer');
    } else {
      console.warn('Databricks workspace URL not configured');
      alert('Databricks workspace URL is not configured. Please configure it in Settings > Configuration > Databricks.');
    }
  } catch (error) {
    console.error('Error opening Genie space:', error);
    alert('Error opening Genie space. Please check the console for details.');
  }
};

/** The Genie chip's click handler. */
export const openSelectedGenieSpace = async (
  event: React.MouseEvent,
  space: GenieSpace | null,
  preferredWorkspaceUrl?: string,
): Promise<void> => {
  // Prevent any bubbling that might interfere
  event.stopPropagation();

  if (!space) {
    console.warn('No Genie space selected');
    return;
  }
  await openGenieSpaceInDatabricks(space.id, preferredWorkspaceUrl);
};
