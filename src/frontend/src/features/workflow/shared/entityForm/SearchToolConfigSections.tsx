/**
 * Config sections for tools both forms offer: Perplexity, Serper and Remote
 * Agent (A2A). Each form shows a section only while its tool is selected.
 */
import React from 'react';
import { Box } from '@mui/material';
import { PerplexityConfigSelector } from '../../../tools/components/configuration/PerplexityConfigSelector';
import { SerperConfigSelector } from '../../../tools/components/configuration/SerperConfigSelector';
import RemoteAgentConfigSelector, { type RemoteAgentToolConfig } from '../../../tools/components/configuration/RemoteAgentConfigSelector';
import type { PerplexityConfig, SerperConfig } from '../../../../types/workflow/config';

interface ConfigSectionProps<T> {
  value: T;
  onChange: (config: T) => void;
}

interface SearchConfigSectionProps<T> extends ConfigSectionProps<T> {
  /** Who the search is configured for, for the helper text. */
  subject: 'agent' | 'task';
}

export const PerplexitySection: React.FC<SearchConfigSectionProps<PerplexityConfig>> = ({ value, onChange, subject }) => (
  <Box sx={{ mt: 2 }}>
    <PerplexityConfigSelector
      value={value}
      onChange={onChange}
      label="Perplexity Configuration"
      helperText={`Configure Perplexity AI search parameters for this ${subject}`}
      fullWidth
    />
  </Box>
);

export const SerperSection: React.FC<SearchConfigSectionProps<SerperConfig>> = ({ value, onChange, subject }) => (
  <Box sx={{ mt: 2 }}>
    <SerperConfigSelector
      value={value}
      onChange={onChange}
      label="Serper Configuration"
      helperText={`Configure Serper.dev search parameters for this ${subject}`}
      fullWidth
    />
  </Box>
);

/**
 * Remote Agent (A2A) configuration — which remotes this agent may delegate to.
 * One delegation tool is built per remote, so an unselected workspace with many
 * remotes buries every other tool.
 */
export const RemoteAgentSection: React.FC<ConfigSectionProps<RemoteAgentToolConfig>> = ({ value, onChange }) => (
  <Box sx={{ mt: 2 }}>
    <RemoteAgentConfigSelector
      value={value}
      onChange={onChange}
    />
  </Box>
);
