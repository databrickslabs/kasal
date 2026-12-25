import { Box, Button, InputAdornment, MenuItem, TextField } from '@mui/material';
import DownloadIcon from '@mui/icons-material/Download';
import SearchIcon from '@mui/icons-material/Search';
import UploadIcon from '@mui/icons-material/Upload';
import type { CatalogController } from './hooks/useCatalogController';

/** The search box, sort control, and flow import/export buttons for the active tab. */
export default function CatalogSearchBar({ vm, showOnlyTab }: { vm: CatalogController; showOnlyTab?: number }) {
  return (
    <Box sx={{ py: 2, display: 'flex', alignItems: 'center', gap: 1.5, flexWrap: 'wrap' }}>
      <Box sx={{ flex: 1 }}>
        <TextField
          placeholder={`Search ${['crews', 'agents', 'tasks', 'flows'][vm.tabValue]}…`}
          inputProps={{ 'aria-label': 'Search catalog' }}
          sx={{ '& .MuiOutlinedInput-root': { borderRadius: 3, bgcolor: 'action.hover' }, '& fieldset': { border: 0 } }}
          size="small"
          fullWidth
          value={vm.searchQuery}
          onChange={(e) => vm.setSearchQuery(e.target.value)}
          inputRef={vm.refs.searchInput}
          autoComplete="off"
          onKeyDown={vm.handleSearchKeyDown}
          InputProps={{
            startAdornment: (
              <InputAdornment position="start">
                <SearchIcon fontSize="small" />
              </InputAdornment>
            ),
          }}
        />
      </Box>
      {(vm.tabValue === 0 || vm.tabValue === 3) && <TextField select size="small" value={vm.catalogSort} onChange={event => vm.setCatalogSort(event.target.value)} SelectProps={{ inputProps: { 'aria-label': 'Sort catalog' } }} sx={{ minWidth: 135, '& fieldset': { border: 0 }, '& .MuiInputBase-root': { borderRadius: 3, bgcolor: 'action.hover' } }}>
        <MenuItem value="recent">Newest first</MenuItem><MenuItem value="name">Name A–Z</MenuItem>
      </TextField>}
      {showOnlyTab === undefined && (
        <Box sx={{ ml: 2, display: 'flex', gap: 1 }}>
          {vm.tabValue === 3 ? (
            <>
              <Button
                startIcon={<UploadIcon />}
                variant="outlined"
                size="small"
                onClick={vm.handleImportFlowClick}
              >
                Import
              </Button>
              <Button
                startIcon={<DownloadIcon />}
                variant="outlined"
                size="small"
                onClick={vm.handleExportAllFlows}
                disabled={vm.flows.length === 0}
              >
                Export Flows
              </Button>
            </>
          ) : null}
        </Box>
      )}
    </Box>
  );
}
