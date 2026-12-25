import React from 'react';
import {
  Box,
  Chip,
  MenuItem,
  Stack,
  TextField,
  ToggleButton,
  ToggleButtonGroup,
  Typography,
} from '@mui/material';
import AccountTreeIcon from '@mui/icons-material/AccountTree';
import BubbleChartIcon from '@mui/icons-material/BubbleChart';
import HubIcon from '@mui/icons-material/Hub';
import ViewAgendaIcon from '@mui/icons-material/ViewAgenda';
import { ALL_RUNS, runOptionLabel } from './recordsBrowserModel';
import { type RecordsBrowserModel } from './useRecordsBrowser';

const ViewModeToggle: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <ToggleButtonGroup
    size="small"
    value={browser.viewMode}
    exclusive
    onChange={(_e, v) => {
      if (v) browser.setViewMode(v);
    }}
  >
    <ToggleButton value="cards" aria-label="cards">
      <ViewAgendaIcon fontSize="small" sx={{ mr: 0.5 }} />
      Records
    </ToggleButton>
    <ToggleButton value="concepts" aria-label="concepts">
      <BubbleChartIcon fontSize="small" sx={{ mr: 0.5 }} />
      Concepts
    </ToggleButton>
    <ToggleButton value="graph" aria-label="graph">
      <AccountTreeIcon fontSize="small" sx={{ mr: 0.5 }} />
      Graph
    </ToggleButton>
    <ToggleButton value="ontology" aria-label="ontology">
      <HubIcon fontSize="small" sx={{ mr: 0.5 }} />
      Ontology
    </ToggleButton>
  </ToggleButtonGroup>
);

const RunSelect: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <TextField
    select
    size="small"
    label="Run"
    value={browser.runsLoaded && browser.selectedRunId ? browser.selectedRunId : ''}
    onChange={(e) => {
      browser.setSelectedRunId(e.target.value);
      browser.setMemoryMode('saved');
      // Only "All runs" reads the entire store. Picking a single run
      // just filters what's already loaded — no full-memory read.
      browser.setLoadAll(e.target.value === ALL_RUNS);
    }}
    disabled={!browser.runsLoaded}
    sx={{ minWidth: 240 }}
  >
    {(!browser.runsLoaded || !browser.selectedRunId) && (
      <MenuItem value="" disabled>
        {browser.runsLoaded ? 'Select a run…' : 'Loading runs…'}
      </MenuItem>
    )}
    {browser.runs.map((r) => (
      <MenuItem key={r.job_id} value={r.job_id}>
        {runOptionLabel(r, browser.latestRunId)}
      </MenuItem>
    ))}
    <MenuItem value={ALL_RUNS}>All runs (full graph)</MenuItem>
  </TextField>
);

/** For a single run: what it SAVED vs what it RECALLED (read). */
const MemoryModeToggle: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <ToggleButtonGroup
    size="small"
    exclusive
    value={browser.memoryMode}
    onChange={(_e, v) => {
      if (!v) return;
      browser.setMemoryMode(v);
      // Recalled memories can come from any past run, so the whole
      // store must be loaded to resolve their ids.
      if (v === 'recalled') browser.setLoadAll(true);
    }}
  >
    <ToggleButton value="saved" aria-label="saved">
      Saved
    </ToggleButton>
    <ToggleButton value="recalled" aria-label="recalled">
      Recalled
    </ToggleButton>
  </ToggleButtonGroup>
);

const PinnedConcepts: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Stack direction="row" spacing={0.5} alignItems="center">
    <Typography variant="caption" color="text.secondary">
      Pinned:
    </Typography>
    {[...browser.filters.selectedCategories].map((key) => {
      const stat = browser.derived.index.categories.get(key);
      return (
        <Chip
          key={key}
          size="small"
          color="primary"
          label={stat?.label || key}
          onDelete={() => browser.toggleCategory(key)}
        />
      );
    })}
  </Stack>
);

/** Row above the main pane: view switch, run picker, lens and pinned concepts. */
export const RecordsToolbar: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Stack direction="row" alignItems="center" spacing={1} sx={{ mb: 1.5 }}>
    <ViewModeToggle browser={browser} />
    <RunSelect browser={browser} />
    {browser.selectedRunId && browser.selectedRunId !== ALL_RUNS && (
      <MemoryModeToggle browser={browser} />
    )}
    {browser.filters.selectedCategories.size > 0 && <PinnedConcepts browser={browser} />}
    <Box sx={{ flexGrow: 1 }} />
    <Typography variant="caption" color="text.secondary">
      Sorted by importance · most recent first
    </Typography>
  </Stack>
);
