import React from 'react';
import { Box } from '@mui/material';
import { usePermissionStore } from '../../../store/permissions';
import { useTeamspaceState } from './groupManagement/useTeamspaceState';
import { useTeamspaceActions } from './groupManagement/useTeamspaceActions';
import {
  AccessDeniedView,
  PermissionsCheckingView,
  TeamspaceLoadingView,
} from './groupManagement/GroupManagementViews';
import { TeamspaceHeader } from './groupManagement/TeamspaceHeader';
import { TeamspaceSearchSection } from './groupManagement/TeamspaceSearchSection';
import { TeamspaceMainGrid } from './groupManagement/TeamspaceMainGrid';
import { TeamspaceGroupMenu, TeamspaceUserMenu } from './groupManagement/TeamspaceMenus';
import { RemoveMemberDialog } from './groupManagement/RemoveMemberDialog';
import { DeleteTeamspaceDialog } from './groupManagement/DeleteTeamspaceDialog';
import { CreateTeamspaceDialog } from './groupManagement/CreateTeamspaceDialog';
import { AddMembersDialog } from './groupManagement/AddMembersDialog';
import { TeamspaceNotificationSnackbar } from './groupManagement/TeamspaceNotificationSnackbar';

const GroupManagement: React.FC = () => {
  // Check permissions
  const { userRole, isSystemAdmin, isLoading: permissionsLoading } = usePermissionStore(state => ({
    userRole: state.userRole,
    isSystemAdmin: state.isSystemAdmin,
    isLoading: state.isLoading
  }));

  const state = useTeamspaceState();
  const actions = useTeamspaceActions(state, isSystemAdmin);

  // Show loading state while permissions are being checked
  if (permissionsLoading) {
    return <PermissionsCheckingView />;
  }

  if (state.loading && state.groups.length === 0) {
    return <TeamspaceLoadingView />;
  }

  // Only allow admin users to access this component
  if (!isSystemAdmin && userRole !== 'admin') {
    return <AccessDeniedView />;
  }

  return (
    <><Box>
      <TeamspaceHeader state={state} actions={actions} />
      <TeamspaceSearchSection state={state} />
      <TeamspaceMainGrid state={state} actions={actions} />
      <TeamspaceGroupMenu state={state} actions={actions} isSystemAdmin={isSystemAdmin} />
      <TeamspaceUserMenu state={state} actions={actions} />
      <RemoveMemberDialog state={state} actions={actions} />
      <DeleteTeamspaceDialog state={state} actions={actions} />
      <CreateTeamspaceDialog state={state} actions={actions} isSystemAdmin={isSystemAdmin} />
      <AddMembersDialog state={state} actions={actions} />
      <TeamspaceNotificationSnackbar state={state} />
    </Box>
    </>
  );
};

export default GroupManagement;
