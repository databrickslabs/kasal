import React from 'react';
import { Box, Button, Paper, Typography } from '@mui/material';
import DownloadIcon from '@mui/icons-material/Download';
import UCMVResultViewer, { isUCMVResult, type UCMVResult } from '../../../executions/components/UCMVResultViewer';
import { GenieSpaceConfigSelector, type GenieSpaceConfig } from '../../../tools/components/configuration/GenieSpaceConfigSelector';
import { CrewOutputRenderer } from '../CrewOutputRenderer';

export interface PreviousOutputBodyProps {
  parsed: Record<string, unknown> | null;
  rawOutput: string;
  editedUCMV: UCMVResult | null;
  onUCMVChange: (result: UCMVResult) => void;
  editedGenieConfig: GenieSpaceConfig | null;
  onGenieConfigChange: (config: GenieSpaceConfig) => void;
  onDownloadExtracted: () => void;
}

const isGenieSpaceConfig = (parsed: Record<string, unknown>): boolean =>
  'space_title' in parsed && 'text_instructions' in parsed;

/** Config-gen output: the extracted-JSON download above the rendered output. */
const ExtractedConfigOutput: React.FC<{ rawOutput: string; onDownloadExtracted: () => void }> = ({
  rawOutput, onDownloadExtracted,
}) => (
  <Box>
    <Box sx={{ display: 'flex', gap: 1, flexWrap: 'wrap', alignItems: 'center', mb: 1 }}>
      <Typography variant="caption" color="text.secondary" sx={{ fontWeight: 600 }}>
        Extracted config:
      </Typography>
      <Button
        size="small"
        variant="outlined"
        startIcon={<DownloadIcon />}
        onClick={onDownloadExtracted}
        title="Download measures.json / mquery.json / relationships.json / pipeline_config.json"
      >
        Download extracted JSON
      </Button>
    </Box>
    <CrewOutputRenderer content={rawOutput} maxHeight={320} />
  </Box>
);

/**
 * The "Previous Crew Output" body: an editable UCMV viewer, an editable Genie
 * Space config, a config-gen output with its JSON download, or the raw output.
 */
const PreviousOutputBody: React.FC<PreviousOutputBodyProps> = ({
  parsed, rawOutput, editedUCMV, onUCMVChange, editedGenieConfig, onGenieConfigChange, onDownloadExtracted,
}) => {
  if (parsed && isUCMVResult(parsed)) {
    return (
      <Paper variant="outlined" sx={{ p: 1.5, maxHeight: 500, overflow: 'auto', bgcolor: 'background.default' }}>
        <UCMVResultViewer
          result={(editedUCMV ?? parsed) as unknown as UCMVResult}
          editable
          onResultChange={onUCMVChange}
        />
      </Paper>
    );
  }
  if (parsed && isGenieSpaceConfig(parsed)) {
    const genieConfig = editedGenieConfig ?? (parsed as unknown as GenieSpaceConfig);
    return (
      <Paper variant="outlined" sx={{ p: 2, maxHeight: 600, overflow: 'auto', bgcolor: 'background.default' }}>
        <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 1 }}>
          Review and edit the auto-generated Genie Space configuration before approving:
        </Typography>
        <GenieSpaceConfigSelector
          value={genieConfig}
          onChange={(config) => onGenieConfigChange(config)}
        />
      </Paper>
    );
  }
  if (parsed && 'proposed_config' in parsed) {
    return <ExtractedConfigOutput rawOutput={rawOutput} onDownloadExtracted={onDownloadExtracted} />;
  }
  return (
    <CrewOutputRenderer content={rawOutput} maxHeight={320} />
  );
};

export default PreviousOutputBody;
