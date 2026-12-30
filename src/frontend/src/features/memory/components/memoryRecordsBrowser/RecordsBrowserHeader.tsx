import React from 'react';
import {
  Box,
  Chip,
  DialogTitle,
  IconButton,
  Paper,
  Stack,
  Tooltip,
  Typography,
} from '@mui/material';
import CloseIcon from '@mui/icons-material/Close';
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutline';
import RefreshIcon from '@mui/icons-material/Refresh';
import { ALL_RUNS, importanceRangeHint } from './recordsBrowserModel';
import { type RecordsBrowserModel } from './useRecordsBrowser';

interface StatTileProps {
  label: string;
  value: string | number;
  hint?: string;
}

const StatTile: React.FC<StatTileProps> = ({ label, value, hint }) => (
  <Paper
    variant="outlined"
    sx={{
      px: 2,
      py: 1.25,
      borderRadius: 2,
      minWidth: 120,
      flex: '1 1 140px',
    }}
  >
    <Typography variant="caption" color="text.secondary">
      {label}
    </Typography>
    <Typography variant="h6" sx={{ lineHeight: 1.1, mt: 0.25 }}>
      {value}
    </Typography>
    {hint && (
      <Typography variant="caption" color="text.secondary">
        {hint}
      </Typography>
    )}
  </Paper>
);

const BrowserTitleRow: React.FC<{ browser: RecordsBrowserModel; onClose: () => void }> = ({
  browser,
  onClose,
}) => (
  <Stack direction="row" alignItems="center" spacing={1.5}>
    <Typography variant="h6" component="div">
      Memory Browser
    </Typography>
    <Chip size="small" label={browser.backendLabel} color={browser.backendColor} variant="outlined" />
    <Box sx={{ flexGrow: 1 }} />
    <Tooltip title="Refresh">
      <IconButton
        size="small"
        onClick={() => {
          browser.loadRuns();
          browser.fetchRecords();
        }}
        disabled={browser.loading}
      >
        <RefreshIcon fontSize="small" />
      </IconButton>
    </Tooltip>
    {browser.deletion.canDelete && (
      <Tooltip title="Delete all memory records for this group">
        <span>
          <IconButton
            size="small"
            color="error"
            onClick={() => browser.deletion.setConfirmOpen(true)}
            disabled={browser.loading || browser.deletion.deleting || browser.records.length === 0}
          >
            <DeleteOutlineIcon fontSize="small" />
          </IconButton>
        </span>
      </Tooltip>
    )}
    <IconButton size="small" onClick={onClose}>
      <CloseIcon fontSize="small" />
    </IconButton>
  </Stack>
);

const BrowserStatTiles: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => {
  const { derived, selectedRunId, total, records, hasMore } = browser;
  const { scopedRecords, index, agentStats, filteredRecords, filtersActive } = derived;
  return (
    <Stack direction="row" spacing={1.5} sx={{ mt: 1.5 }} useFlexGap flexWrap="wrap">
      <StatTile
        label="Records"
        value={selectedRunId === ALL_RUNS ? (total || records.length) : scopedRecords.length}
        hint={
          selectedRunId === ALL_RUNS
            ? hasMore ? `${records.length} loaded` : 'all runs'
            : `this run · ${total} total`
        }
      />
      <StatTile
        label="Concepts"
        value={index.categories.size}
        hint={`${agentStats.length} agent${agentStats.length === 1 ? '' : 's'}`}
      />
      <StatTile
        label="Avg importance"
        value={index.avgImportance.toFixed(2)}
        hint={importanceRangeHint(scopedRecords)}
      />
      <StatTile label="Visible" value={filteredRecords.length} hint={filtersActive ? 'filtered' : 'all'} />
    </Stack>
  );
};

/** Dialog title: backend chip, refresh / delete / close actions and the stat tiles. */
export const RecordsBrowserHeader: React.FC<{ browser: RecordsBrowserModel; onClose: () => void }> = ({
  browser,
  onClose,
}) => (
  <DialogTitle sx={{ pb: 1 }}>
    <BrowserTitleRow browser={browser} onClose={onClose} />
    <BrowserStatTiles browser={browser} />
  </DialogTitle>
);
