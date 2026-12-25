import React from 'react';
import { Alert, Box, DialogContent, LinearProgress } from '@mui/material';
import { RecordsFilterSidebar } from './RecordsFilterSidebar';
import { RecordsMainPane } from './RecordsMainPane';
import { RecordsToolbar } from './RecordsToolbar';
import { type RecordsBrowserModel } from './useRecordsBrowser';

/** Dialog body: load progress, load error, filter sidebar and the main pane. */
export const RecordsBrowserContent: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <DialogContent dividers sx={{ p: 0 }}>
    {browser.loading && <LinearProgress />}
    {browser.error && (
      <Alert severity="error" sx={{ m: 2 }}>
        {browser.error}
      </Alert>
    )}

    <Box sx={{ display: 'flex', minHeight: 520 }}>
      <RecordsFilterSidebar browser={browser} />

      <Box sx={{ flex: 1, p: 2, overflow: 'auto', maxHeight: 'calc(90vh - 220px)' }}>
        <RecordsToolbar browser={browser} />
        <RecordsMainPane browser={browser} />
      </Box>
    </Box>
  </DialogContent>
);
