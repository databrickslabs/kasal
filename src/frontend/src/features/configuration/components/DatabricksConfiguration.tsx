import React from 'react';
import { Typography, Box, CircularProgress } from '@mui/material';
import InstalledDatabricksStorage from './InstalledDatabricksStorage';
import { useDatabricksConfiguration } from './databricksConfiguration/useDatabricksConfiguration';
import { DatabricksConnectionSection } from './databricksConfiguration/DatabricksConnectionSection';
import { KnowledgeVolumeSection, VolumeUploadsSection } from './databricksConfiguration/DatabricksVolumeSections';
import { DatabricksActions } from './databricksConfiguration/DatabricksActions';

interface DatabricksConfigurationProps {
  onSaved?: () => void;
}

const DatabricksConfiguration: React.FC<DatabricksConfigurationProps> = ({ onSaved }) => {
  const state = useDatabricksConfiguration(onSaved);
  const { config } = state;

  if (state.initialLoading) {
    return (
      <Box sx={{ display: 'flex', justifyContent: 'center', alignItems: 'center', minHeight: 200 }}>
        <CircularProgress />
        <Typography variant="body2" sx={{ ml: 2 }}>
          Loading Databricks configuration...
        </Typography>
      </Box>
    );
  }

  return (
    <Box>
      <DatabricksConnectionSection state={state} />

      {/* Volume Configuration Section */}
      {config.installation_managed ? <InstalledDatabricksStorage config={config} /> : (
        <>
          <VolumeUploadsSection state={state} />
          {/* Knowledge Source Volume Configuration Section */}
          <KnowledgeVolumeSection state={state} />
        </>
      )}

      <DatabricksActions state={state} />
    </Box>
  );
};

export default DatabricksConfiguration;
