import React from 'react';
import {
  Box,
  Button,
  InputAdornment,
  Slider,
  Stack,
  TextField,
  Typography,
} from '@mui/material';
import FilterAltIcon from '@mui/icons-material/FilterAlt';
import SearchIcon from '@mui/icons-material/Search';
import { AgentFilterList, ConceptFilterList } from './FilterLists';
import { type RecordsBrowserModel } from './useRecordsBrowser';

const SearchField: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <TextField
    fullWidth
    size="small"
    placeholder="Search content, scope, categories"
    value={browser.filters.search}
    onChange={(e) => browser.setSearch(e.target.value)}
    sx={{ mb: 2 }}
    InputProps={{
      startAdornment: (
        <InputAdornment position="start">
          <SearchIcon fontSize="small" />
        </InputAdornment>
      ),
    }}
  />
);

const ImportanceSlider: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <>
    <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 0.5 }}>
      Importance range
    </Typography>
    <Slider
      size="small"
      value={browser.filters.importanceRange}
      onChange={(_e, v) => browser.setImportanceRange(v as [number, number])}
      valueLabelDisplay="auto"
      valueLabelFormat={(v) => v.toFixed(2)}
      min={0}
      max={1}
      step={0.05}
      marks={[
        { value: 0, label: '0' },
        { value: 0.5, label: '.5' },
        { value: 1, label: '1' },
      ]}
    />
  </>
);

/** Left-hand filter column: search, importance range, agents and concepts. */
export const RecordsFilterSidebar: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Box
    sx={{
      width: 260,
      flexShrink: 0,
      borderRight: '1px solid',
      borderColor: 'divider',
      p: 2,
      overflowY: 'auto',
      maxHeight: 'calc(90vh - 220px)',
    }}
  >
    <Stack direction="row" alignItems="center" spacing={1} sx={{ mb: 1.5 }}>
      <FilterAltIcon fontSize="small" />
      <Typography variant="subtitle2">Filters</Typography>
      {browser.derived.filtersActive && (
        <Button size="small" onClick={browser.resetFilters} sx={{ ml: 'auto', minWidth: 0 }}>
          clear
        </Button>
      )}
    </Stack>

    <SearchField browser={browser} />
    <ImportanceSlider browser={browser} />
    <AgentFilterList browser={browser} />
    <ConceptFilterList browser={browser} />
  </Box>
);
