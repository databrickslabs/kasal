import { Alert, Box, DialogContent } from '@mui/material';
import CatalogHeaderBar from './CatalogHeaderBar';
import CatalogSearchBar from './CatalogSearchBar';
import CatalogCrewsPanel from './CatalogCrewsPanel';
import CatalogAgentsPanel from './CatalogAgentsPanel';
import CatalogTasksPanel from './CatalogTasksPanel';
import CatalogFlowsPanel from './CatalogFlowsPanel';
import type { CatalogController } from './hooks/useCatalogController';

/** The dialog's content: banners, tab header, search row, and the visible panels. */
export default function CatalogDialogBody({ vm, showOnlyTab, hideFlowsTab }: { vm: CatalogController; showOnlyTab?: number; hideFlowsTab: boolean }) {
  return (
    <DialogContent onKeyDown={vm.handleDialogKeyDown} data-tour="catalog-dialog" sx={{ px: 3, pb: 3, '& .MuiButton-outlined': { border: 0, color: 'text.secondary', bgcolor: 'action.hover', borderRadius: 2 }, '& .MuiTabs-indicator': { display: 'none' }, '& .MuiTab-root': { minHeight: 40, borderRadius: 2, mx: 0.25, color: 'text.secondary' }, '& .MuiTab-root.Mui-selected': { color: 'text.primary', bgcolor: 'action.selected' } }}>
      {vm.error && (
        <Alert severity="error" sx={{ mb: 2 }}>
          {vm.error}
        </Alert>
      )}
      {vm.importSuccess && (
        <Alert severity="success" sx={{ mb: 2 }}>
          {vm.importSuccess}
        </Alert>
      )}

      <Box sx={{ width: '100%' }}>
        <CatalogHeaderBar vm={vm} showOnlyTab={showOnlyTab} hideFlowsTab={hideFlowsTab} />

        {/* Search and action buttons */}
        <CatalogSearchBar vm={vm} showOnlyTab={showOnlyTab} />

        {(showOnlyTab === undefined || showOnlyTab === 0) && (
          <CatalogCrewsPanel vm={vm} showOnlyTab={showOnlyTab} />
        )}

        {(showOnlyTab === undefined || showOnlyTab === 1) && (
          <CatalogAgentsPanel vm={vm} showOnlyTab={showOnlyTab} />
        )}

        {(showOnlyTab === undefined || showOnlyTab === 2) && (
          <CatalogTasksPanel vm={vm} showOnlyTab={showOnlyTab} />
        )}

        {vm.kasalFlowEnabled && (showOnlyTab === undefined || showOnlyTab === 3) && (
          <CatalogFlowsPanel vm={vm} />
        )}
      </Box>
    </DialogContent>
  );
}
