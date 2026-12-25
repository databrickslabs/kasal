import React from 'react';
import { Box, Typography, TextField, Button, Alert, Tabs, Tab } from '@mui/material';
import { GenieAccordion } from './GenieSpaceSections';
import type { GenieJsonLoader } from './useGenieSpaceState';

/** "Load Config from JSON": upload a file or paste a document to fill every field at once. */
export const GenieJsonLoadSection: React.FC<{ loader: GenieJsonLoader; disabled: boolean }> = ({ loader, disabled }) => {
  const { jsonTab, jsonPasteText, jsonError, jsonSuccess } = loader;
  return (
    <GenieAccordion title="Load Config from JSON (optional)">
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
        <Typography variant="caption" color="text.secondary">
          Upload or paste a Genie Space config JSON to populate all fields at once. Existing values are overwritten only for matching keys.
        </Typography>
        <Tabs value={jsonTab} onChange={(_, v) => loader.handleTabChange(v)}>
          <Tab label="Upload File" />
          <Tab label="Paste JSON" />
        </Tabs>
        {jsonTab === 0 && (
          <Box>
            <Button variant="outlined" component="label" size="small" disabled={disabled}>
              Choose JSON file
              <input type="file" accept=".json,application/json" hidden onChange={loader.handleFileUpload} />
            </Button>
          </Box>
        )}
        {jsonTab === 1 && (
          <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
            <TextField
              label="Paste JSON here"
              value={jsonPasteText}
              onChange={(e) => loader.setJsonPasteText(e.target.value)}
              disabled={disabled}
              fullWidth
              multiline
              minRows={5}
              size="small"
              placeholder={'{\n  "space_title": "My Space",\n  "catalog": "my_catalog",\n  ...\n}'}
            />
            <Button
              variant="contained"
              size="small"
              onClick={loader.handlePasteApply}
              disabled={disabled || !jsonPasteText.trim()}
              sx={{ alignSelf: 'flex-start' }}
            >
              Apply
            </Button>
          </Box>
        )}
        {jsonSuccess && <Alert severity="success" variant="outlined">{jsonSuccess}</Alert>}
        {jsonError && <Alert severity="error" variant="outlined">{jsonError}</Alert>}
      </Box>
    </GenieAccordion>
  );
};
