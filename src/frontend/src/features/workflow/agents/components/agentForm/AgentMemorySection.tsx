/**
 * The agent's memory embedding settings.
 */
import React from 'react';
import {
  Accordion,
  AccordionDetails,
  AccordionSummary,
  Alert,
  Divider,
  FormControl,
  Grid,
  InputLabel,
  MenuItem,
  Select,
  TextField,
  Typography,
} from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import type { AgentFormData, AgentSectionProps } from './agentFormModel';

type EmbedderConfig = AgentFormData['embedder_config'];

const EMBEDDING_PROVIDERS: ReadonlyArray<[value: string, label: string]> = [
  ['databricks', 'Databricks (Default)'],
  ['openai', 'OpenAI'],
  ['ollama', 'Ollama'],
  ['google', 'Google AI'],
  ['azure', 'Azure OpenAI'],
  ['vertex', 'Vertex AI'],
  ['cohere', 'Cohere'],
  ['voyage', 'VoyageAI'],
  ['huggingface', 'HuggingFace'],
  ['watson', 'Watson'],
  ['bedrock', 'Amazon Bedrock'],
];

// Default model per provider; any other provider starts on OpenAI's.
const DEFAULT_EMBEDDING_MODELS = new Map([
  ['databricks', 'databricks-gte-large-en'],
  ['ollama', 'nomic-embed-text'],
  ['google', 'text-embedding-004'],
]);

const withProvider = (embedderConfig: EmbedderConfig, newProvider: string) => {
  const currentConfig = embedderConfig || {};
  return {
    ...currentConfig,
    provider: newProvider,
    config: {
      ...((currentConfig as { config?: Record<string, unknown> }).config || {}),
      model: DEFAULT_EMBEDDING_MODELS.get(newProvider) ?? 'text-embedding-3-small'
    }
  };
};

const withConfigField = (
  embedderConfig: EmbedderConfig,
  fallback: NonNullable<EmbedderConfig>,
  field: 'model' | 'url',
  value: string,
) => {
  const currentConfig = embedderConfig || fallback;
  const currentInnerConfig = currentConfig.config || {};
  return {
    ...currentConfig,
    config: {
      ...currentInnerConfig,
      [field]: value
    }
  };
};

const configValue = (embedderConfig: EmbedderConfig, field: 'model' | 'url') =>
  (embedderConfig?.config as Record<string, unknown>)?.[field];

const EmbeddingProviderSelect: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Grid item xs={12} md={6}>
    <FormControl fullWidth disabled={!formData.memory}>
      <InputLabel>Embedding Provider</InputLabel>
      <Select
        value={formData.embedder_config?.provider || 'databricks'}
        onChange={(e) => onChange('embedder_config', withProvider(formData.embedder_config, e.target.value))}
        label="Embedding Provider"
      >
        {EMBEDDING_PROVIDERS.map(([value, label]) => (
          <MenuItem key={value} value={value}>{label}</MenuItem>
        ))}
      </Select>
    </FormControl>
  </Grid>
);

const EmbeddingModelField: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Grid item xs={12} md={6}>
    <TextField
      fullWidth
      label="Embedding Model"
      value={configValue(formData.embedder_config, 'model') || 'databricks-gte-large-en'}
      onChange={(e) => onChange('embedder_config', withConfigField(
        formData.embedder_config,
        { provider: 'databricks', config: { model: 'databricks-gte-large-en' } },
        'model',
        e.target.value,
      ))}
      disabled={!formData.memory}
      helperText="Model to use for text embeddings (e.g., databricks-gte-large-en for Databricks, text-embedding-3-small for OpenAI)"
    />
  </Grid>
);

// Ollama server URL — backend falls back to OLLAMA_API_BASE when empty
const OllamaUrlField: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Grid item xs={12} md={6}>
    <TextField
      fullWidth
      label="Ollama URL"
      value={configValue(formData.embedder_config, 'url') || ''}
      onChange={(e) => onChange('embedder_config', withConfigField(
        formData.embedder_config,
        { provider: 'ollama', config: { model: 'nomic-embed-text' } },
        'url',
        e.target.value,
      ))}
      disabled={!formData.memory}
      placeholder="http://localhost:11434"
      helperText="Ollama server for embeddings; leave empty to use the backend's OLLAMA_API_BASE"
    />
  </Grid>
);

export const AgentMemorySection: React.FC<AgentSectionProps> = (props) => (
  <Accordion>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography>Memory Configuration</Typography>
    </AccordionSummary>
    <AccordionDetails>
      <Grid container spacing={2}>
        <Grid item xs={12}>
          <Typography variant="subtitle2" sx={{ mb: 1 }}>
            Memory provides agents with the ability to remember past interactions and context
          </Typography>
        </Grid>
        <EmbeddingProviderSelect {...props} />
        <EmbeddingModelField {...props} />
        {props.formData.embedder_config?.provider === 'ollama' && <OllamaUrlField {...props} />}

        {/* Memory Storage Backend Info.
            The per-type breakdown that used to sit here (Short-Term /
            Long-Term / Entity) described the LEGACY architecture and was
            removed: memory is now a single unified store behind one
            StorageBackend (see backend services/memory/backend_factory.py),
            so naming three types described something that no longer
            exists. The "Databricks Vector Search" backend label went with
            it — that memory backend was retired and a `databricks` memory
            config now degrades to the local store. Vector Search itself is
            still used, but for knowledge and documentation, not memory. */}
        <Grid item xs={12}>
          <Divider sx={{ my: 2 }} />
          <Alert severity="info" sx={{ mt: 2 }}>
            <Typography variant="body2">
              Memory storage is configured globally in the Configuration
              settings, and shared by every agent.
            </Typography>
          </Alert>
        </Grid>
      </Grid>
    </AccordionDetails>
  </Accordion>
);
