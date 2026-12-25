import { Box, Typography, Grid, Alert } from '@mui/material';
import { useWorkspaceOverviewData } from './workspaceOverview/useWorkspaceOverviewData';
import { effectiveMcpServers } from './workspaceOverview/workspaceOverviewModel';
import { WorkspaceInfoCard } from './workspaceOverview/WorkspaceInfoCard';
import {
  ConfigureButton,
  DatabricksPanel,
  EnabledItemsPanel,
  KnowledgePanel,
  MemoryPanel,
  VolumePanel,
} from './workspaceOverview/WorkspaceStatusPanels';

interface WorkspaceOverviewProps {
  embedded?: boolean;
  onConfigureSection?: (section: string) => void;
}

function WorkspaceOverview({ onConfigureSection, embedded = false }: WorkspaceOverviewProps): JSX.Element {
  const data = useWorkspaceOverviewData();
  const { databricksConfig, userRole } = data;

  // Tools returned here are already the enabled, effective set for this workspace
  const enabledTools = data.tools.map(tool => ({ key: `${tool.title}-${tool.id}`, name: tool.title, groupId: tool.group_id }));
  const enabledMcpServers = effectiveMcpServers(data.mcpServers)
    .filter(s => s.enabled !== false)
    .map(server => ({ key: `${server.name}-${server.id}`, name: server.name, groupId: server.group_id }));

  if (data.loading) {
    return (
      <Box sx={{ p: 3 }}>
        <Typography>Loading teamspace information...</Typography>
      </Box>
    );
  }

  if (data.error) {
    return (
      <Box sx={{ p: 3 }}>
        <Alert severity="error">{data.error}</Alert>
      </Box>
    );
  }

  return (
    <Box>
      {/* Workspace Header */}
      {!embedded && <Box sx={{ mb: 3 }}>
        <Typography variant="h5" gutterBottom>
          Teamspace Configuration Overview
        </Typography>
        <Typography variant="body2" color="text.secondary">
          Manage your teamspace settings and configurations
        </Typography>
      </Box>}

      {/* Workspace Info Card */}
      <WorkspaceInfoCard
        workspaceInfo={data.workspaceInfo}
        isPersonalWorkspace={data.isPersonalWorkspace}
        userRole={userRole}
        embedded={embedded}
      />

      {/* Configuration Status */}
      <Typography variant="h6" sx={{ mb: 2 }}>
        Configuration Status
      </Typography>

      <Grid container spacing={2}>
        <DatabricksPanel config={databricksConfig} mlflowSettings={data.mlflowSettings} embedded={embedded} />
        <MemoryPanel config={data.memoryConfig} embedded={embedded} />
        <VolumePanel config={databricksConfig} embedded={embedded} />
        <KnowledgePanel config={databricksConfig} embedded={embedded} />
        <EnabledItemsPanel title="Tools" items={enabledTools} emptyText="No tools enabled for this teamspace" embedded={embedded} />
        <EnabledItemsPanel
          title="MCP Servers"
          items={enabledMcpServers}
          emptyText="No MCP servers enabled for this teamspace"
          embedded={embedded}
          action={onConfigureSection && <ConfigureButton onClick={() => onConfigureSection('mcp')} />}
        />
      </Grid>

      {/* Admin Notice */}
      {userRole === 'admin' && (
        <Alert severity="info" sx={{ mt: 3 }}>
          <Typography variant="body2">
            As a teamspace admin, you can configure all teamspace-specific settings including
            Databricks integration, memory backend, and storage volumes. Use the navigation
            menu to access each configuration section.
          </Typography>
        </Alert>
      )}
    </Box>
  );
}

export default WorkspaceOverview;
