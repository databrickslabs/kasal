import React from 'react';
import {
  Alert,
  Box,
  Paper,
  Table,
  TableBody,
  TableCell,
  TableContainer,
  TableHead,
  TableRow,
  Typography,
} from '@mui/material';
import Button from '@mui/material/Button';
import DownloadIcon from '@mui/icons-material/Download';
import type { FallbackExtractRow } from '../ucmvResultTypes';
import { downloadJson } from './ucmvDownloads';

const preSx = { m: 0, fontSize: '0.72rem', whiteSpace: 'pre-wrap', wordBreak: 'break-word' };

const Dash: React.FC = () => <Typography variant="caption" color="text.secondary">—</Typography>;

const MeasuresCell: React.FC<{ measures: FallbackExtractRow['measures'] }> = ({ measures }) => {
  if (measures.length === 0) return <Dash />;
  return (
    <>
      {measures.map((m, i) => (
        <Box key={i} sx={{ mb: 0.75 }}>
          <Typography variant="caption" sx={{ fontWeight: 600 }}>{m.measure_name}</Typography>
          {m.dax_expression && (
            <Box component="pre" sx={{ ...preSx, color: 'text.secondary' }}>
              {m.dax_expression}
            </Box>
          )}
        </Box>
      ))}
    </>
  );
};

const FallbackRow: React.FC<{ row: FallbackExtractRow }> = ({ row }) => (
  <TableRow hover>
    <TableCell sx={{ verticalAlign: 'top', fontFamily: 'monospace', fontSize: '0.8rem', whiteSpace: 'nowrap' }}>
      {row.table_name}
    </TableCell>
    <TableCell sx={{ verticalAlign: 'top', maxWidth: 380 }}>
      {row.mquery ? (
        <Box component="pre" sx={{ ...preSx, maxHeight: 160, overflow: 'auto' }}>
          {row.mquery}
        </Box>
      ) : (
        <Dash />
      )}
    </TableCell>
    <TableCell sx={{ verticalAlign: 'top' }}>
      <MeasuresCell measures={row.measures} />
    </TableCell>
  </TableRow>
);

/** Worst-case fallback: no views generated → show the per-table extract
    (M-Query source + associated measures/DAX) so the run still yields
    something usable. */
const UCMVFallbackExtract: React.FC<{ rows: FallbackExtractRow[] }> = ({ rows }) => (
  <Box sx={{ flexGrow: 1, minHeight: 0, overflow: 'auto' }}>
    <Alert severity="warning" sx={{ mb: 1.5 }}>
      No UC Metric Views could be generated for this model (its tables are
      sourced from raw Power Query M without a resolvable SQL source). The
      extracted source material is shown below so you can build the views
      manually or feed it into the M-Query conversion step.
    </Alert>
    <Box sx={{ mb: 1, display: 'flex', gap: 1 }}>
      <Button
        size="small"
        variant="outlined"
        startIcon={<DownloadIcon />}
        onClick={() => downloadJson(rows as unknown[], 'ucmv_fallback_extract.json')}
      >
        Download Extract (JSON)
      </Button>
    </Box>
    <TableContainer component={Paper} variant="outlined">
      <Table size="small" stickyHeader>
        <TableHead>
          <TableRow>
            <TableCell sx={{ fontWeight: 600 }}>Table</TableCell>
            <TableCell sx={{ fontWeight: 600 }}>M-Query source</TableCell>
            <TableCell sx={{ fontWeight: 600 }}>Measures (DAX)</TableCell>
          </TableRow>
        </TableHead>
        <TableBody>
          {rows.map((row) => <FallbackRow key={row.table_name} row={row} />)}
        </TableBody>
      </Table>
    </TableContainer>
  </Box>
);

export default UCMVFallbackExtract;
