import { useState, useEffect } from 'react';
import toast from 'react-hot-toast';
import type { MeasureConversionConfig } from '../../../../types/config/converter';
import { ConverterService } from '../../../../api/tools/ConverterService';
import { usePowerBIOAuth } from '../../../../hooks/usePowerBIOAuth';
import {
  DEFAULT_MEASURE_CONVERSION_CONFIG,
  buildRunConfig,
  conversionDescription,
  conversionJobName,
  requestErrorMessage,
  validateConversionConfig,
  type MeasureConfigUpdate
} from './measureConverterModel';

export interface MeasureConverterOptions {
  onRun?: (config: MeasureConversionConfig) => void;
  onSave?: (config: MeasureConversionConfig, name: string) => void;
  initialConfig?: Partial<MeasureConversionConfig>;
}

/** Hand a run to the caller's `onRun`, or create a converter job directly. */
async function submitConversion(finalConfig: MeasureConversionConfig, onRun?: MeasureConverterOptions['onRun']) {
  // Call the provided onRun callback if exists
  if (onRun) {
    await onRun(finalConfig);
    toast.success('Conversion started successfully');
    return;
  }
  // Or create a job directly
  const job = await ConverterService.createJob({
    source_format: finalConfig.inbound_connector,
    target_format: finalConfig.outbound_format,
    configuration: finalConfig,
    name: conversionJobName(finalConfig),
  });
  toast.success(`Job created: ${job.id}`);
}

/** Hand a save to the caller's `onSave`, or store the configuration directly. */
async function saveConversion(config: MeasureConversionConfig, name: string, onSave?: MeasureConverterOptions['onSave']) {
  if (onSave) {
    await onSave(config, name);
    return;
  }
  await ConverterService.saveConfiguration({
    name,
    source_format: config.inbound_connector,
    target_format: config.outbound_format,
    configuration: config,
    description: conversionDescription(config),
  });
}

/** The "Save Configuration" name prompt and the save action. */
function useConverterSave(
  config: MeasureConversionConfig,
  onSave: MeasureConverterOptions['onSave'],
  setIsLoading: (loading: boolean) => void,
) {
  const [configName, setConfigName] = useState('');
  const [showSaveDialog, setShowSaveDialog] = useState(false);

  const handleSave = async () => {
    if (!configName.trim()) {
      toast.error('Please enter a configuration name');
      return;
    }

    setIsLoading(true);
    try {
      await saveConversion(config, configName, onSave);
      toast.success('Configuration saved successfully');
      setShowSaveDialog(false);
      setConfigName('');
    } catch (err) {
      const errorMessage = requestErrorMessage(err, 'Save failed');
      toast.error(errorMessage);
    } finally {
      setIsLoading(false);
    }
  };

  const cancelSave = () => {
    setShowSaveDialog(false);
    setConfigName('');
  };

  return {
    configName,
    setConfigName,
    showSaveDialog,
    openSaveDialog: () => setShowSaveDialog(true),
    cancelSave,
    handleSave,
  };
}

/** Form state, Microsoft sign-in, and the run and save actions of the converter form. */
export function useMeasureConverter({ onRun, onSave, initialConfig }: MeasureConverterOptions) {
  const [config, setConfig] = useState<MeasureConversionConfig>({
    ...DEFAULT_MEASURE_CONVERSION_CONFIG,
    ...initialConfig,
  });

  const [isLoading, setIsLoading] = useState(false);
  const [error, setError] = useState<string | undefined>();
  const save = useConverterSave(config, onSave, setIsLoading);

  // Power BI OAuth hook - only used when auth_method is 'user_oauth'
  // Uses separate OAuth client ID field (different from Service Principal client_id)
  const oauth = usePowerBIOAuth({
    // This client ID should be configured in your Azure App Registration for OAuth
    clientId: config.powerbi_oauth_client_id || '',
  });

  // Update config when prop changes
  useEffect(() => {
    if (initialConfig) {
      setConfig(prev => ({ ...prev, ...initialConfig }));
    }
  }, [initialConfig]);

  const update: MeasureConfigUpdate = (patch) => setConfig({ ...config, ...patch });

  const handleRun = async () => {
    const validationError = validateConversionConfig(config, {
      isAuthenticated: oauth.isAuthenticated,
      accessToken: oauth.accessToken,
    });
    if (validationError) {
      setError(validationError);
      return;
    }

    setError(undefined);
    setIsLoading(true);

    // Build final config with access token if using OAuth
    const finalConfig = buildRunConfig(config, oauth.accessToken);

    try {
      await submitConversion(finalConfig, onRun);
    } catch (err) {
      const errorMessage = requestErrorMessage(err, 'Conversion failed');
      setError(errorMessage);
      toast.error(errorMessage);
    } finally {
      setIsLoading(false);
    }
  };

  return {
    ...save,
    config,
    update,
    oauth,
    isLoading,
    error,
    clearError: () => setError(undefined),
    handleRun,
  };
}

export type MeasureConverterState = ReturnType<typeof useMeasureConverter>;
