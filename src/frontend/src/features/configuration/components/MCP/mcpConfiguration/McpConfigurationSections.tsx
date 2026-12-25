import React from 'react';
import {
  Typography,
  Box,
  Alert,
  Button,
  CircularProgress,
  IconButton,
  Paper,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Menu,
  MenuItem,
  ListItemIcon,
  ListItemText,
  Snackbar,
} from '@mui/material';
import CloudIcon from '@mui/icons-material/Cloud';
import StorageIcon from '@mui/icons-material/Storage';
import AddIcon from '@mui/icons-material/Add';
import EditNoteIcon from '@mui/icons-material/EditNote';
import CloseIcon from '@mui/icons-material/Close';
import { useTranslation } from 'react-i18next';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import DatabricksMcpCatalog from '../DatabricksMcpCatalog';
import type { McpNotification } from './mcpConfigModel';
import { sortServersByName } from './mcpConfigModel';
import { type McpServerHandlers, McpServerCard } from './McpServerCard';

export const McpLoadingView: React.FC = () => (
  <Box sx={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: 200 }}>
    <CircularProgress />
    <Typography variant="body2" sx={{ ml: 2 }}>
      Loading MCP configuration...
    </Typography>
  </Box>
);

export const McpLoadErrorView: React.FC<{ error: string; onRetry: () => void }> = ({ error, onRetry }) => (
  <Box sx={{ minHeight: 200 }}>
    <Alert severity="error" sx={{ mb: 2 }}>
      {error}
    </Alert>
    <Button variant="outlined" onClick={() => onRetry()}>
      Retry
    </Button>
  </Box>
);

export const McpPageHeader: React.FC<{ isSystem: boolean }> = ({ isSystem }) => {
  const { t } = useTranslation();
  return (
    <Box sx={{
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'space-between',
      mb: 3
    }}>
      <Box sx={{ display: 'flex', flexDirection: 'column' }}>
        <Box data-settings-page-title sx={{ display: 'flex', alignItems: 'center' }}>
          <CloudIcon sx={{ mr: 1.5, color: 'primary.main', fontSize: '1.4rem' }} />
          <Typography data-settings-page-title variant="h6">
            {isSystem
              ? t('configuration.mcp.globalTitle', { defaultValue: 'Global MCP Servers' })
              : t('configuration.mcp.title', { defaultValue: 'MCP Server Configuration' })}
          </Typography>
        </Box>
        <Typography variant="body2" color="text.secondary" sx={{ mt: 0.5 }}>
          {isSystem
            ? t('configuration.mcp.globalSubtitle', {
                defaultValue:
                  'MCP servers available to all teamspaces. Teamspace admins can disable any of these for their own teamspace.',
              })
            : t('configuration.mcp.workspaceSubtitle', {
                defaultValue:
                  'MCP servers usable in this teamspace — globally-available ones (inherited) plus this teamspace’s own. Disabling hides a server from this teamspace only.',
              })}
        </Typography>
      </Box>
    </Box>
  );
};

interface AddServerControlsProps {
  addMenuAnchor: null | HTMLElement;
  setAddMenuAnchor: (anchor: null | HTMLElement) => void;
  setCatalogOpen: (open: boolean) => void;
  onAddServer: () => void;
}

const AddServerMenu: React.FC<AddServerControlsProps> = ({
  addMenuAnchor,
  setAddMenuAnchor,
  setCatalogOpen,
  onAddServer,
}) => {
  const { t } = useTranslation();
  return (
    <Menu
      anchorEl={addMenuAnchor}
      open={Boolean(addMenuAnchor)}
      onClose={() => setAddMenuAnchor(null)}
    >
      <MenuItem
        onClick={() => {
          setAddMenuAnchor(null);
          onAddServer();
        }}
      >
        <ListItemIcon>
          <EditNoteIcon fontSize="small" />
        </ListItemIcon>
        <ListItemText
          primary={t('configuration.mcp.addManual', { defaultValue: 'Manual entry' })}
          secondary={t('configuration.mcp.addManualHelp', {
            defaultValue: 'Enter a server URL and auth by hand',
          })}
        />
      </MenuItem>
      <MenuItem
        onClick={() => {
          setAddMenuAnchor(null);
          setCatalogOpen(true);
        }}
      >
        <ListItemIcon>
          <StorageIcon fontSize="small" />
        </ListItemIcon>
        <ListItemText
          primary={t('configuration.mcp.addCatalog', { defaultValue: 'Databricks catalog' })}
          secondary={t('configuration.mcp.addCatalogHelp', {
            defaultValue: 'Pick from the workspace’s Databricks MCPs',
          })}
        />
      </MenuItem>
    </Menu>
  );
};

const AddServerControls: React.FC<AddServerControlsProps> = (props) => {
  const { t } = useTranslation();
  return (
    <Box sx={{ display: 'flex', gap: 1, flexWrap: 'wrap' }}>
      <Button variant="contained" size="small" startIcon={<StorageIcon />} onClick={() => props.setCatalogOpen(true)}>
        Browse Databricks
      </Button>
      <Button
        variant="outlined"
        size="small"
        startIcon={<AddIcon />}
        onClick={(e) => props.setAddMenuAnchor(e.currentTarget)}
      >
        {t('configuration.mcp.addServer', { defaultValue: 'Add Server' })}
      </Button>
      <AddServerMenu {...props} />
    </Box>
  );
};

interface ServerListProps extends McpServerHandlers {
  servers: MCPServerConfig[];
  isSystem: boolean;
}

const McpServerList: React.FC<ServerListProps> = ({ servers, isSystem, ...handlers }) => {
  const { t } = useTranslation();
  if (servers.length === 0) {
    return (
      <Typography variant="body2" color="text.secondary" align="center" sx={{ py: 3 }}>
        {isSystem
          ? t('configuration.mcp.noServers', { defaultValue: 'No MCP servers configured yet.' })
          : t('configuration.mcp.noWorkspaceServers', {
              defaultValue: 'No MCP servers have been made available globally yet.',
            })}
      </Typography>
    );
  }
  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      {sortServersByName(servers).map((server) => (
        <McpServerCard key={server.id} server={server} isSystem={isSystem} {...handlers} />
      ))}
    </Box>
  );
};

type ServersPanelProps = ServerListProps & AddServerControlsProps;

/** The "MCP Servers" card: its header (with the system view's add controls) and the server list. */
export const McpServersPanel: React.FC<ServersPanelProps> = (props) => {
  const { t } = useTranslation();
  const { addMenuAnchor, setAddMenuAnchor, setCatalogOpen, onAddServer, ...listProps } = props;
  return (
    <Paper
      variant="outlined"
      sx={{
        p: 3,
        mb: 3,
        bgcolor: 'background.paper',
        borderRadius: 2
      }}
    >
      <Box sx={{
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        mb: 2
      }}>
        <Typography variant="subtitle1" fontWeight="medium">
          {t('configuration.mcp.servers', { defaultValue: 'MCP Servers' })}
        </Typography>
        {/* Only the global (system) view registers servers; the workspace view
            consumes the globally-enabled set and toggles it per workspace. */}
        {props.isSystem && (
          <AddServerControls
            addMenuAnchor={addMenuAnchor}
            setAddMenuAnchor={setAddMenuAnchor}
            setCatalogOpen={setCatalogOpen}
            onAddServer={onAddServer}
          />
        )}
      </Box>

      <Box sx={{ mt: 2 }}>
        <McpServerList {...listProps} />
      </Box>
    </Paper>
  );
};

interface CatalogDialogProps {
  open: boolean;
  onClose: () => void;
  servers: MCPServerConfig[];
  onChanged: () => void;
}

/**
 * Databricks MCP catalog — lazily mounted behind "Add Server → Databricks
 * catalog" so the (potentially large) catalog is fetched only on demand, not on
 * every page load. A system admin picks an MCP here and it's registered as a
 * base/global server available to all workspaces.
 */
export const McpCatalogDialog: React.FC<CatalogDialogProps> = ({ open, onClose, servers, onChanged }) => {
  const { t } = useTranslation();
  return (
    <Dialog
      open={open}
      onClose={onClose}
      fullWidth
      maxWidth="lg"
      PaperProps={{ sx: { borderRadius: 2, height: '85vh' } }}
    >
      <DialogTitle sx={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
        <Box sx={{ display: 'flex', alignItems: 'center' }}>
          <StorageIcon sx={{ mr: 1, color: 'primary.main' }} />
          <Typography variant="h6">
            {t('configuration.mcp.catalogDialogTitle', {
              defaultValue: 'Add from Databricks Catalog',
            })}
          </Typography>
        </Box>
        <IconButton onClick={onClose} size="small">
          <CloseIcon />
        </IconButton>
      </DialogTitle>
      <DialogContent dividers>
        {/* Only mount when open → the catalog is fetched on demand. */}
        {open && (
          <DatabricksMcpCatalog
            registeredServers={servers}
            onChanged={onChanged}
            scope="global"
            embedded
          />
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose} variant="contained">
          {t('common.done', { defaultValue: 'Done' })}
        </Button>
      </DialogActions>
    </Dialog>
  );
};

export const McpNotificationSnackbar: React.FC<{ notification: McpNotification; onClose: () => void }> = ({
  notification,
  onClose,
}) => (
  <Snackbar
    open={notification.open}
    autoHideDuration={6000}
    onClose={onClose}
    anchorOrigin={{ vertical: 'bottom', horizontal: 'right' }}
  >
    <Alert severity={notification.severity} onClose={onClose}>
      {notification.message}
    </Alert>
  </Snackbar>
);
