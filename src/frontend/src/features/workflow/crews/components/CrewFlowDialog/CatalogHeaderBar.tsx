import { Box, Button, Tab, Tabs } from '@mui/material';
import AccountTreeIcon from '@mui/icons-material/AccountTree';
import AssignmentIcon from '@mui/icons-material/Assignment';
import DownloadIcon from '@mui/icons-material/Download';
import FileUploadIcon from '@mui/icons-material/FileUpload';
import GroupIcon from '@mui/icons-material/Group';
import PersonIcon from '@mui/icons-material/Person';
import type { CatalogController } from './hooks/useCatalogController';

/** Tabs and the import/export buttons above the search row. */
export default function CatalogHeaderBar({ vm, showOnlyTab, hideFlowsTab }: { vm: CatalogController; showOnlyTab?: number; hideFlowsTab: boolean }) {
  if (showOnlyTab === undefined) {
    // Show all tabs when opened from catalog
    return (
      <Box sx={{ borderBottom: 0, display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 2, flexWrap: 'wrap' }}>
        <Tabs value={vm.tabValue} onChange={vm.handleTabChange} aria-label="catalog tabs" variant="scrollable" scrollButtons="auto" sx={{ minWidth: 0, maxWidth: '100%' }}>
          <Tab icon={<PersonIcon />} iconPosition="start" label="Crews" id="crew-tab-0" aria-controls="tabpanel-0" sx={{ textTransform: 'none' }} />
          <Tab icon={<GroupIcon />} iconPosition="start" label="Agents" id="agent-tab-1" aria-controls="tabpanel-1" sx={{ textTransform: 'none' }} />
          <Tab icon={<AssignmentIcon />} iconPosition="start" label="Tasks" id="task-tab-2" aria-controls="tabpanel-2" sx={{ textTransform: 'none' }} />
          {vm.kasalFlowEnabled && !hideFlowsTab && (
            <Tab icon={<AccountTreeIcon />} iconPosition="start" label="Flows" id="flow-tab-3" aria-controls="tabpanel-3" sx={{ textTransform: 'none' }} />
          )}
        </Tabs>
        <Box sx={{ display: 'flex', gap: 1 }}>
          <Button startIcon={<FileUploadIcon />} variant="outlined" size="small" onClick={vm.handleBulkImportClick}>
            Import
          </Button>
          <Button startIcon={<DownloadIcon />} variant="outlined" size="small" onClick={vm.handleExportEverything} disabled={vm.crews.length === 0 && vm.flows.length === 0 && vm.agents.length === 0 && vm.tasks.length === 0}>
            Export
          </Button>
        </Box>
      </Box>
    );
  }
  if (showOnlyTab === 3) {
    // Show import/export buttons when showing only Flows tab
    return (
      <Box sx={{ borderBottom: 0, display: 'flex', alignItems: 'center', justifyContent: 'flex-end', gap: 1, py: 1 }}>
        <Button startIcon={<FileUploadIcon />} variant="outlined" size="small" onClick={vm.handleImportFlowClick}>
          Import Flow
        </Button>
        <Button startIcon={<DownloadIcon />} variant="outlined" size="small" onClick={vm.handleExportAllFlows} disabled={vm.flows.length === 0}>
          Export All Flows
        </Button>
      </Box>
    );
  }
  return null;
}
