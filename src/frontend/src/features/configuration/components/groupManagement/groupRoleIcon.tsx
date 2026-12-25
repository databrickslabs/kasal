import React from 'react';
import {
  AdminPanelSettings as AdminIcon,
  Edit as EditIcon,
  Person as PersonIcon,
} from '@mui/icons-material';

/** Icon shown for a role; returns an element so MUI can clone it into chips. */
export function getRoleIcon(role: string): React.ReactElement {
  switch (role) {
    case 'admin':
      return <AdminIcon fontSize="small" />;
    case 'editor':
      return <EditIcon fontSize="small" />;
    case 'operator':
      return <PersonIcon fontSize="small" />;
    default:
      return <PersonIcon fontSize="small" />;
  }
}
