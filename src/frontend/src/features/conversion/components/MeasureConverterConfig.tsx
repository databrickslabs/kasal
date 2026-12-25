/**
 * Measure Converter Configuration Component
 * Universal converter with dropdown-based FROM/TO selection
 */

import React from 'react';
import { Paper, Typography, Alert, Divider } from '@mui/material';
import type { MeasureConversionConfig } from '../../../types/config/converter';
import { useMeasureConverter } from './measureConverter/useMeasureConverter';
import {
  ConverterActions,
  GeneralOptionsSection,
  InboundSection,
  OutboundSection,
} from './measureConverter/MeasureConverterSections';

interface MeasureConverterConfigProps {
  onRun?: (config: MeasureConversionConfig) => void;
  onSave?: (config: MeasureConversionConfig, name: string) => void;
  initialConfig?: Partial<MeasureConversionConfig>;
}

export const MeasureConverterConfig: React.FC<MeasureConverterConfigProps> = ({
  onRun,
  onSave,
  initialConfig,
}) => {
  const converter = useMeasureConverter({ onRun, onSave, initialConfig });
  const { config, update, error } = converter;

  return (
    <Paper sx={{ p: 3 }}>
      <Typography variant="h5" gutterBottom>
        Measure Conversion Pipeline
      </Typography>
      <Typography variant="body2" color="text.secondary" paragraph>
        Universal converter with flexible source and target selection
      </Typography>

      {error && (
        <Alert severity="error" sx={{ mb: 2 }} onClose={converter.clearError}>
          {error}
        </Alert>
      )}

      <Divider sx={{ my: 2 }} />

      {/* ===== INBOUND CONNECTOR SELECTION ===== */}
      <InboundSection converter={converter} />

      <Divider sx={{ my: 3 }} />

      {/* ===== OUTBOUND FORMAT SELECTION ===== */}
      <OutboundSection config={config} update={update} />

      <Divider sx={{ my: 3 }} />

      {/* ===== GENERAL OPTIONS ===== */}
      <GeneralOptionsSection config={config} update={update} />

      {/* ===== ACTION BUTTONS ===== */}
      <ConverterActions converter={converter} />
    </Paper>
  );
};

export default MeasureConverterConfig;
