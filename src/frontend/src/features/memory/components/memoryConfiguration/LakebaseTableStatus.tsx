import React from 'react';
import { Box, Button, Chip, Divider, Paper, Typography } from '@mui/material';
import {
  CheckCircle as CheckCircleIcon,
  Error as ErrorIcon,
  Storage as StorageIcon,
} from '@mui/icons-material';
import type { LakebaseTableStats } from './types';

const cellSx = { px: 2, py: 1.5 } as const;

const headerCellSx = (align: 'left' | 'center' | 'right') => ({ px: 2, py: 1, textAlign: align });

/** Per-table status rows: type, name, ready/missing and row count. */
const LakebaseTableStatsTable: React.FC<{ stats: LakebaseTableStats }> = ({ stats }) => (
  <Paper variant="outlined" sx={{ overflow: 'hidden' }}>
    <Box component="table" sx={{ width: '100%', borderCollapse: 'collapse' }}>
      <Box component="thead">
        <Box component="tr" sx={{ bgcolor: 'action.hover' }}>
          <Box component="th" sx={headerCellSx('left')}>
            <Typography variant="caption" fontWeight={600} color="text.secondary">Type</Typography>
          </Box>
          <Box component="th" sx={headerCellSx('left')}>
            <Typography variant="caption" fontWeight={600} color="text.secondary">Table Name</Typography>
          </Box>
          <Box component="th" sx={headerCellSx('center')}>
            <Typography variant="caption" fontWeight={600} color="text.secondary">Status</Typography>
          </Box>
          <Box component="th" sx={headerCellSx('right')}>
            <Typography variant="caption" fontWeight={600} color="text.secondary">Rows</Typography>
          </Box>
        </Box>
      </Box>
      <Box component="tbody">
        {Object.entries(stats).map(([type, stat]) => (
          <Box component="tr" key={type} sx={{ '&:not(:last-child)': { borderBottom: '1px solid', borderColor: 'divider' } }}>
            <Box component="td" sx={cellSx}>
              <Typography variant="body2" fontWeight={500} sx={{ textTransform: 'capitalize' }}>
                {type.replace(/_/g, ' ')}
              </Typography>
            </Box>
            <Box component="td" sx={cellSx}>
              <Typography variant="body2" color="text.secondary" sx={{ fontFamily: 'monospace', fontSize: '0.8rem' }}>
                {stat.table_name}
              </Typography>
            </Box>
            <Box component="td" sx={{ px: 2, py: 1.5, textAlign: 'center' }}>
              {stat.exists ? (
                <Chip icon={<CheckCircleIcon />} label="Ready" color="success" size="small" variant="outlined" sx={{ height: 22, fontSize: '0.75rem' }} />
              ) : (
                <Chip icon={<ErrorIcon />} label="Missing" color="error" size="small" variant="outlined" sx={{ height: 22, fontSize: '0.75rem' }} />
              )}
            </Box>
            <Box component="td" sx={{ px: 2, py: 1.5, textAlign: 'right' }}>
              <Typography variant="body2" color="text.secondary">
                {stat.exists ? stat.row_count.toLocaleString() : '—'}
              </Typography>
            </Box>
          </Box>
        ))}
      </Box>
    </Box>
  </Paper>
);

/** Memory tables section, shown once stats are loaded or tables were initialized. */
export const LakebaseTableStatus: React.FC<{
  lakebaseTableStats: LakebaseTableStats | null;
  tablesInitialized: boolean;
  onBrowseMemory: () => void;
}> = ({ lakebaseTableStats, tablesInitialized, onBrowseMemory }) => {
  if (!lakebaseTableStats && !tablesInitialized) return null;

  return (
    <>
      <Divider />
      <Box>
        <Box sx={{ display: 'flex', alignItems: 'center', mb: 1.5 }}>
          <Typography variant="subtitle2" color="text.secondary" sx={{ textTransform: 'uppercase', fontSize: '0.7rem', letterSpacing: '0.08em' }}>
            Memory Tables
          </Typography>
          {tablesInitialized && (
            <Chip
              icon={<CheckCircleIcon />}
              label="Active"
              color="success"
              size="small"
              sx={{ ml: 1.5, height: 22 }}
            />
          )}
          <Box sx={{ flexGrow: 1 }} />
          <Button
            variant="outlined"
            size="small"
            startIcon={<StorageIcon />}
            onClick={onBrowseMemory}
            disabled={!tablesInitialized}
          >
            Browse Memory
          </Button>
        </Box>
        {lakebaseTableStats ? (
          <LakebaseTableStatsTable stats={lakebaseTableStats} />
        ) : (
          <Typography variant="body2" color="text.secondary">
            Tables initialized. Click &quot;Refresh Status&quot; to see details.
          </Typography>
        )}
      </Box>
    </>
  );
};
