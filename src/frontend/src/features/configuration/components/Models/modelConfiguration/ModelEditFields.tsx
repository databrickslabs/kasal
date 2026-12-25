import React from 'react';
import {
  Typography,
  TextField,
  FormControl,
  InputLabel,
  Select,
  MenuItem,
  SelectChangeEvent,
  Divider,
} from '@mui/material';
import { useTranslation } from 'react-i18next';

import ModelEndpointFields from '../ModelEndpointFields';
import ThinkingFields from '../../../models/components/ThinkingFields';
import {
  type EditableModel,
  type FieldErrors,
  type ModelField,
  PROVIDER_OPTIONS,
  acceptsParam,
  numberInputValue,
} from './modelConfigModel';

const ROUNDED_INPUT_SX = {
  '& .MuiOutlinedInput-root': {
    borderRadius: 1.5,
  }
};

interface ModelFieldsProps {
  model: EditableModel;
  errors: FieldErrors;
  onTextChange: (field: ModelField) => (e: React.ChangeEvent<HTMLInputElement>) => void;
}

interface IdentityFieldsProps extends ModelFieldsProps {
  isNew: boolean;
  onSelectChange: (field: ModelField) => (event: SelectChangeEvent<string>) => void;
  onParamsChange: (params: Record<string, unknown>) => void;
}

/** Key, name, provider and the provider's endpoint fields. */
export const ModelIdentityFields: React.FC<IdentityFieldsProps> = ({
  model,
  errors,
  isNew,
  onTextChange,
  onSelectChange,
  onParamsChange,
}) => {
  const { t } = useTranslation();
  return (
    <>
      <TextField
        label={t('configuration.models.key', { defaultValue: 'Model Key' })}
        value={model.key || ''}
        onChange={onTextChange('key')}
        fullWidth
        required
        disabled={!isNew}
        error={!!errors.key}
        size="medium"
        sx={ROUNDED_INPUT_SX}
        helperText={errors.key || t('configuration.models.keyHelp', { defaultValue: 'Unique identifier for this model' })}
      />

      <TextField
        label={t('configuration.models.name', { defaultValue: 'Model Name' })}
        value={model.name || ''}
        onChange={onTextChange('name')}
        fullWidth
        required
        error={!!errors.name}
        size="medium"
        sx={ROUNDED_INPUT_SX}
        helperText={errors.name || t('configuration.models.nameHelp', { defaultValue: 'Full name of the model (e.g., "gpt-4-turbo-preview")' })}
      />

      <FormControl fullWidth size="medium" sx={ROUNDED_INPUT_SX}>
        <InputLabel>
          {t('configuration.models.provider', { defaultValue: 'Provider' })}
        </InputLabel>
        <Select
          value={model.provider || ''}
          onChange={onSelectChange('provider')}
          label={t('configuration.models.provider', { defaultValue: 'Provider' })}
        >
          <MenuItem value="">
            <em>{t('common.none', { defaultValue: 'None' })}</em>
          </MenuItem>
          {PROVIDER_OPTIONS.map(option => (
            <MenuItem key={option.value} value={option.value}>{option.label}</MenuItem>
          ))}
        </Select>
      </FormControl>

      <ModelEndpointFields
        provider={model.provider}
        params={model.params}
        onChange={onParamsChange}
      />
    </>
  );
};

interface NumberFieldProps {
  label: string;
  help: string;
  value: number | undefined;
  error: string | undefined;
  onChange: (e: React.ChangeEvent<HTMLInputElement>) => void;
  inputProps: Record<string, number>;
}

const NumberParamField: React.FC<NumberFieldProps> = ({ label, help, value, error, onChange, inputProps }) => (
  <TextField
    label={label}
    value={numberInputValue(value)}
    onChange={onChange}
    type="number"
    fullWidth
    inputProps={inputProps}
    error={!!error}
    size="medium"
    sx={ROUNDED_INPUT_SX}
    helperText={error || help}
  />
);

/** Temperature (unless refused), context window and output-token limit. */
export const ModelParameterFields: React.FC<ModelFieldsProps> = ({ model, errors, onTextChange }) => {
  const { t } = useTranslation();
  return (
    <>
      <Divider sx={{ my: 1.5 }} />
      <Typography variant="subtitle1" color="text.primary" fontWeight="medium" sx={{ pt: 1.5 }}>
        {t('configuration.models.parameters', { defaultValue: 'Model Parameters' })}
      </Typography>

      {/* Hidden when this endpoint refuses it. `refused_params` is derived
          server-side from measured per-model capability, so the dialog can
          no longer offer `temperature` on a model like claude-opus-5 that
          answers it with a 400. */}
      {acceptsParam(model, 'temperature') && (
      <NumberParamField
        label={t('configuration.models.temperature', { defaultValue: 'Temperature' })}
        help={t('configuration.models.temperatureHelp', { defaultValue: 'Controls randomness (0.0 to 2.0)' })}
        value={model.temperature}
        error={errors.temperature}
        onChange={onTextChange('temperature')}
        inputProps={{ step: 0.1, min: 0, max: 2 }}
      />
      )}

      <NumberParamField
        label={t('configuration.models.contextWindow', { defaultValue: 'Context Window' })}
        help={t('configuration.models.contextWindowHelp', { defaultValue: 'Maximum token context length' })}
        value={model.context_window}
        error={errors.context_window}
        onChange={onTextChange('context_window')}
        inputProps={{ min: 1 }}
      />

      <NumberParamField
        label={t('configuration.models.maxOutputTokens', { defaultValue: 'Max Output Tokens' })}
        help={t('configuration.models.maxOutputTokensHelp', { defaultValue: 'Maximum tokens to generate' })}
        value={model.max_output_tokens}
        error={errors.max_output_tokens}
        onChange={onTextChange('max_output_tokens')}
        inputProps={{ min: 1 }}
      />
    </>
  );
};

interface ModelThinkingFieldsProps {
  model: EditableModel;
  onPatch: (patch: Partial<EditableModel>) => void;
}

/**
 * Thinking controls, gated by what this model accepts: a token budget,
 * an effort level, or neither. The server decides which — see
 * backend core/llm/model_capabilities.py — because the two shapes are
 * mutually exclusive and the wrong one is a 400.
 */
export const ModelThinkingFields: React.FC<ModelThinkingFieldsProps> = ({ model, onPatch }) => {
  const { t } = useTranslation();
  return (
    <ThinkingFields
      thinkingMode={model.thinking_mode}
      allowedEfforts={model.allowed_efforts}
      returnsThinkingText={model.returns_thinking_text}
      enabled={!!model.extended_thinking}
      onEnabledChange={value => onPatch({ extended_thinking: value })}
      budgetTokens={model.thinking_budget_tokens ?? null}
      onBudgetTokensChange={value => onPatch({ thinking_budget_tokens: value })}
      effort={model.reasoning_effort ?? null}
      onEffortChange={value => onPatch({ reasoning_effort: value })}
      unsupportedHint={t('configuration.models.noThinking', {
        defaultValue: 'This model exposes no thinking or reasoning-depth controls.',
      })}
    />
  );
};
