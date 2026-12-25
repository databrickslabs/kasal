import React from 'react';
import { Box, Typography, Grid, Chip, Card, CardContent } from '@mui/material';
import GroupIcon from '@mui/icons-material/Group';
import AdminPanelSettingsIcon from '@mui/icons-material/AdminPanelSettings';
import { embeddedSurfaceSx, type WorkspaceInfo } from './workspaceOverviewModel';

const InfoField: React.FC<{ label: string; children: React.ReactNode }> = ({ label, children }) => (
  <Grid item xs={12} md={6}>
    <Typography variant="body2" color="text.secondary" gutterBottom>
      {label}
    </Typography>
    {children}
  </Grid>
);

/** Name, type, the user's role and (for a shared teamspace) members and creation date. */
export const WorkspaceInfoCard: React.FC<{
  workspaceInfo: WorkspaceInfo | null;
  isPersonalWorkspace: boolean;
  userRole: string | null | undefined;
  embedded: boolean;
}> = ({ workspaceInfo, isPersonalWorkspace, userRole, embedded }) => (
  <Card sx={{ mb: 3, ...embeddedSurfaceSx(embedded) }}>
    <CardContent>
      <Box sx={{ display: 'flex', alignItems: 'center', mb: 2 }}>
        <GroupIcon sx={{ mr: 1, color: 'primary.main' }} />
        <Typography variant="h6">
          {workspaceInfo?.name || 'Teamspace'}
        </Typography>
      </Box>

      <Grid container spacing={2}>
        <InfoField label="Type">
          <Typography variant="body1">
            {isPersonalWorkspace ? 'Personal Space' : 'Teamspace'}
          </Typography>
        </InfoField>

        <InfoField label="Your Role">
          <Chip
            label={userRole || 'Unknown'}
            size="small"
            color={userRole === 'admin' ? 'primary' : 'default'}
            icon={userRole === 'admin' ? <AdminPanelSettingsIcon /> : undefined}
          />
        </InfoField>

        {!isPersonalWorkspace && (
          <>
            <InfoField label="Members">
              <Typography variant="body1">
                {workspaceInfo?.member_count || 0} members
              </Typography>
            </InfoField>

            <InfoField label="Created">
              <Typography variant="body1">
                {workspaceInfo?.created_at
                  ? new Date(workspaceInfo.created_at).toLocaleDateString()
                  : 'N/A'}
              </Typography>
            </InfoField>
          </>
        )}
      </Grid>
    </CardContent>
  </Card>
);
