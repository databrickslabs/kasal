import React from 'react';
import { Alert, Box } from '@mui/material';
import { MemoryTuningPanel } from '../MemoryTuningPanel';
import type { LakebaseController } from './useLakebaseMemory';
import { LakebaseSetupGuide } from './LakebaseSetupGuide';
import { LakebaseConnectionSection } from './LakebaseConnectionSection';
import { LakebaseConfigSection } from './LakebaseConfigSection';
import { LakebaseTableStatus } from './LakebaseTableStatus';

/** Lakebase (pgvector) backend panel: status, setup guide, connection, config and tables. */
export const LakebasePanel: React.FC<{ lakebase: LakebaseController; onBrowseMemory: () => void }> = ({
  lakebase,
  onBrowseMemory,
}) => {
  const { lakebaseStatus, setLakebaseStatus, lakebaseConfig, lakebaseTableStats } = lakebase;

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2.5 }}>

      {/* Status alert or info */}
      {lakebaseStatus ? (
        <Alert
          severity={lakebaseStatus.success ? 'success' : 'error'}
          onClose={() => setLakebaseStatus(null)}
          sx={{ '& .MuiAlert-message': { whiteSpace: 'pre-line' } }}
        >
          {lakebaseStatus.message}
        </Alert>
      ) : (
        <Alert severity="info">
          Uses your existing Lakebase PostgreSQL instance with pgvector for vector similarity search.
          Memory tables are created alongside your application tables — no additional infrastructure required.
        </Alert>
      )}

      <LakebaseSetupGuide />

      {/* Connection section */}
      <LakebaseConnectionSection lakebase={lakebase} />

      {/* Configuration and setup sections */}
      <LakebaseConfigSection lakebase={lakebase} />

      {/* Table Status Display */}
      <LakebaseTableStatus
        lakebaseTableStats={lakebaseTableStats}
        tablesInitialized={Boolean(lakebaseConfig.tables_initialized)}
        onBrowseMemory={onBrowseMemory}
      />

      {/* Recall-speed & memory-LLM tuning. Persisted with the Lakebase
          config via the Save Configuration / Initialize Tables buttons. */}
      <MemoryTuningPanel />
    </Box>
  );
};
