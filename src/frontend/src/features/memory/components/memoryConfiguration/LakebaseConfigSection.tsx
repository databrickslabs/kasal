import React from 'react';
import { Box, Button, CircularProgress, Divider, TextField, Typography } from '@mui/material';
import { Refresh as RefreshIcon, Save as SaveIcon, Storage as StorageIcon } from '@mui/icons-material';
import LakebaseRoleField from '../LakebaseRoleField';
import type { LakebaseController } from './useLakebaseMemory';

const sectionTitleSx = { mb: 1.5, textTransform: 'uppercase', fontSize: '0.7rem', letterSpacing: '0.08em' } as const;

/** Embedding dimension and database role fields. */
const LakebaseConfigFields: React.FC<{ lakebase: LakebaseController }> = ({ lakebase }) => {
  const { lakebaseConfig, setLakebaseConfig } = lakebase;
  return (
    <Box>
      <Typography variant="subtitle2" color="text.secondary" sx={sectionTitleSx}>
        Configuration
      </Typography>
      <TextField
        fullWidth
        label="Embedding Dimension"
        type="number"
        size="small"
        value={lakebaseConfig.embedding_dimension || 1024}
        onChange={(e) => {
          setLakebaseConfig(prev => ({
            ...prev,
            embedding_dimension: parseInt(e.target.value) || 1024,
          }));
        }}
        helperText="Must match your embedding model (1024 for databricks-gte-large-en)"
      />
      <LakebaseRoleField
        value={lakebaseConfig.db_role}
        onChange={(db_role) => setLakebaseConfig(prev => ({ ...prev, db_role }))}
      />
    </Box>
  );
};

/** Table initialization, save and status-refresh buttons. */
const LakebaseSetupActions: React.FC<{ lakebase: LakebaseController }> = ({ lakebase }) => {
  const {
    lakebaseConfig,
    lakebaseLoading,
    handleInitializeTables,
    handleSaveLakebaseConfig,
    handleRefreshTableStatus,
  } = lakebase;
  return (
    <>
      <Box sx={{ display: 'flex', gap: 1.5, alignItems: 'center' }}>
        <Button
          variant="contained"
          startIcon={lakebaseLoading ? <CircularProgress size={18} /> : <StorageIcon />}
          disabled={lakebaseLoading || !lakebaseConfig.instance_name}
          onClick={handleInitializeTables}
          sx={{ py: 1 }}
        >
          {lakebaseConfig.tables_initialized ? 'Re-initialize Tables' : 'Initialize Tables'}
        </Button>
        <Button
          variant="outlined"
          startIcon={<SaveIcon />}
          disabled={!lakebaseConfig.instance_name}
          onClick={handleSaveLakebaseConfig}
          sx={{ py: 1 }}
        >
          Save Configuration
        </Button>
        <Button
          variant="text"
          size="small"
          startIcon={<RefreshIcon />}
          disabled={lakebaseLoading || !lakebaseConfig.instance_name}
          onClick={handleRefreshTableStatus}
        >
          Refresh Status
        </Button>
      </Box>
      <Typography variant="caption" color="text.secondary" sx={{ mt: 0.5, display: 'block' }}>
        Enables pgvector extension and creates memory tables with HNSW indexes
      </Typography>
    </>
  );
};

/** Configuration fields, then the Setup block (table initialization and saving). */
export const LakebaseConfigSection: React.FC<{ lakebase: LakebaseController }> = ({ lakebase }) => (
  <>
    <LakebaseConfigFields lakebase={lakebase} />

    <Divider />

    <Box>
      <Typography variant="subtitle2" color="text.secondary" sx={sectionTitleSx}>
        Setup
      </Typography>
      <LakebaseSetupActions lakebase={lakebase} />
    </Box>
  </>
);
