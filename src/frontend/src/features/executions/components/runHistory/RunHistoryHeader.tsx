import React, { useState } from 'react';
import { Box, IconButton, TextField, Typography, Menu, MenuItem } from '@mui/material';
import { History, X, ArrowDownWideNarrow } from 'lucide-react';
import DeleteIcon from '@mui/icons-material/Delete';
import SearchIcon from '@mui/icons-material/Search';
import InsightsIcon from '@mui/icons-material/Insights';
import type { Run } from '../../../../api/execution/ExecutionHistoryService';
import RunActivityOverview from '../RunActivityOverview';
import { RunFilter } from './../runActivityOverviewUtils';
import { sortArrow } from './runHistoryUtils';

interface TitleRowProps {
  title: string;
  onClose?: () => void;
}

const TitleRow: React.FC<TitleRowProps> = ({ title, onClose }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, mb: 0.5 }}>
    <History size={20} strokeWidth={1.7} />
    <Typography component="h2" sx={{ fontSize: 15, fontWeight: 600, letterSpacing: '-0.025em', flex: 1 }}>{title}</Typography>
    {onClose && <IconButton size="small" aria-label={`Close ${title.toLowerCase()}`} onClick={onClose}><X size={18} /></IconButton>}
  </Box>
);

interface SearchFieldProps {
  dark: boolean;
  searchQuery: string;
  onSearchChange: React.ChangeEventHandler<HTMLInputElement>;
}

const SearchField: React.FC<SearchFieldProps> = ({ dark, searchQuery, onSearchChange }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, flex: 1, minWidth: 0, bgcolor: 'action.hover', borderRadius: 2.5, px: 1.25, py: 0.5, '&:focus-within': { boxShadow: dark ? '0 0 0 2px #65717E' : '0 0 0 2px #CDD2D8' } }}>
    <SearchIcon sx={{ fontSize: 18, color: 'text.secondary' }} />
    <TextField fullWidth size="small" variant="standard" placeholder="Search runs" value={searchQuery} onChange={onSearchChange} onKeyDown={e => e.stopPropagation()}
      inputProps={{ 'aria-label': 'Search runs' }} InputProps={{ disableUnderline: true }} sx={{ '& .MuiInputBase-root': { fontSize: 13 } }} />
  </Box>
);

export interface HistoryOptionsProps {
  sortField: string;
  sortOrder: string;
  onSort: (field: 'created_at' | 'status') => void;
  onOpenRecipes: () => void;
  /** Offer "delete all runs" (teamspace-wide view and allowed to). */
  offerDeleteAll: boolean;
  hasRuns: boolean;
  deleteAllLabel: string;
  onDeleteAll: () => void;
}

/** The "History options" menu: sorting, reuse insights and "delete all runs". */
const HistoryOptionsMenu: React.FC<HistoryOptionsProps> = ({
  sortField, sortOrder, onSort, onOpenRecipes, offerDeleteAll, hasRuns, deleteAllLabel, onDeleteAll,
}) => {
  const [anchorEl, setAnchorEl] = useState<HTMLButtonElement | null>(null);
  const close = () => setAnchorEl(null);
  return (
    <>
      <IconButton size="small" aria-label="History options" aria-haspopup="menu" aria-expanded={Boolean(anchorEl)} onClick={e => setAnchorEl(e.currentTarget)}><ArrowDownWideNarrow size={19} /></IconButton>
      <Menu anchorEl={anchorEl} open={Boolean(anchorEl)} onClose={close} PaperProps={{ sx: { borderRadius: 3, boxShadow: '0 8px 32px rgba(16,24,40,0.14)' } }}>
        <MenuItem selected={sortField === 'created_at'} onClick={() => { onSort('created_at'); close(); }} sx={{ fontSize: 13 }}>Sort by date {sortArrow(sortField, 'created_at', sortOrder)}</MenuItem>
        <MenuItem selected={sortField === 'status'} onClick={() => { onSort('status'); close(); }} sx={{ fontSize: 13 }}>Sort by status {sortArrow(sortField, 'status', sortOrder)}</MenuItem>
        <MenuItem onClick={() => { close(); onOpenRecipes(); }} sx={{ fontSize: 13, gap: 1 }}><InsightsIcon fontSize="small" />Reuse insights</MenuItem>
        {offerDeleteAll && <MenuItem disabled={!hasRuns} onClick={() => { close(); onDeleteAll(); }} sx={{ fontSize: 13, gap: 1, color: 'error.main' }}><DeleteIcon fontSize="small" />{deleteAllLabel}</MenuItem>}
      </Menu>
    </>
  );
};

export interface RunHistoryHeaderProps extends TitleRowProps, SearchFieldProps {
  embedded: boolean;
  /** Session-scoped (a job list) rather than the whole teamspace. */
  scoped: boolean;
  runs: Run[];
  statusFilter: RunFilter;
  onStatusFilterChange: (value: RunFilter) => void;
  options: HistoryOptionsProps;
}

/** Title, description, status overview, search and the options menu. */
const RunHistoryHeader: React.FC<RunHistoryHeaderProps> = ({
  title, onClose, embedded, scoped, runs, statusFilter, onStatusFilterChange, dark, searchQuery, onSearchChange, options,
}) => (
  <Box sx={{ px: { xs: 2, sm: 3 }, pt: 2, pb: 1.5, flexShrink: 0 }}>
    {!embedded && <TitleRow title={title} onClose={onClose} />}
    <Typography sx={{ fontSize: 12, color: 'text.secondary', mb: 2 }}>{scoped ? 'Follow the work in this session and return to its results.' : 'Crew and flow executions across your teamspace, including scheduled and API runs.'}</Typography>
    <RunActivityOverview runs={runs} value={statusFilter} onChange={onStatusFilterChange} />
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
      <SearchField dark={dark} searchQuery={searchQuery} onSearchChange={onSearchChange} />
      <HistoryOptionsMenu {...options} />
    </Box>
  </Box>
);

export default RunHistoryHeader;
