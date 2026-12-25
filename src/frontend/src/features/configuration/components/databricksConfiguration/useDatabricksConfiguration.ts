import React, { useState, useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { AxiosError } from 'axios';
import {
  DatabricksService,
  DatabricksConfig,
  DatabricksTokenStatus,
  DatabricksConnectionStatus
} from '../../../../api/databricks/DatabricksService';
import { MemoryBackendService } from '../../../../api/memory/MemoryBackendService';
import {
  MemoryBackendType,
  isValidMemoryBackendConfig,
  isKnowledgeCapableMemoryConfig
} from '../../../../types/config/memoryBackend';
import { useKnowledgeConfigStore } from '../../../../store/knowledgeConfigStore';
import apiClient from '../../../../shared/api/client';
import { DEFAULT_DATABRICKS_CONFIG, knowledgeToolWanted, missingRequiredFields } from './databricksConfigModel';
import { syncKnowledgeSearchTool } from './knowledgeToolSync';

type Setter<T> = React.Dispatch<React.SetStateAction<T>>;

export interface DatabricksNotification {
  open: boolean;
  message: string;
  severity: 'success' | 'error';
}

interface MemoryStatusSetters {
  setIsMemoryBackendConfigured: Setter<boolean>;
  setMemoryBackendType: Setter<MemoryBackendType | null>;
}

/** Check the memory backend configuration for knowledge sources (Lakebase pgvector). */
async function checkMemoryBackendConfig({ setIsMemoryBackendConfigured, setMemoryBackendType }: MemoryStatusSetters) {
  try {
    const memoryConfig = await MemoryBackendService.getConfig();
    if (memoryConfig && isValidMemoryBackendConfig(memoryConfig)) {
      // Knowledge sources require a Lakebase pgvector backend (where knowledge
      // embeddings are stored); the default ChromaDB backend is not supported.
      const isConfigured = isKnowledgeCapableMemoryConfig(memoryConfig);

      setIsMemoryBackendConfigured(!!isConfigured);
      setMemoryBackendType(memoryConfig.backend_type);
    } else {
      setIsMemoryBackendConfigured(false);
      setMemoryBackendType(null);
    }
  } catch (error) {
    console.error('Error checking memory backend configuration:', error);
    setIsMemoryBackendConfigured(false);
    setMemoryBackendType(null);
  }
}

interface LoadSetters {
  setConfig: Setter<DatabricksConfig>;
  setTokenStatus: Setter<DatabricksTokenStatus | null>;
  setWorkspaceUrlFromBackend: Setter<string>;
}

/** Bring the knowledge search tool in line with the saved config and memory backend at load. */
async function syncKnowledgeToolOnLoad(savedConfig: DatabricksConfig) {
  try {
    await syncKnowledgeSearchTool(
      async () => {
        // Check memory backend configuration (Lakebase pgvector)
        const memoryConfig = await MemoryBackendService.getConfig();
        return knowledgeToolWanted(savedConfig, isKnowledgeCapableMemoryConfig(memoryConfig));
      },
      (enabled) => `Initial sync: DatabricksKnowledgeSearchTool ${enabled ? 'enabled' : 'disabled'}`,
    );
  } catch (toolError) {
    console.error('Failed to sync tool state on load:', toolError);
  }
}

/** Read the workspace URL, the saved config and its token status. */
async function loadDatabricksConfig({ setConfig, setTokenStatus, setWorkspaceUrlFromBackend }: LoadSetters) {
  try {
    const databricksService = DatabricksService.getInstance();

    // Fetch workspace URL from backend environment
    try {
      const envInfo = await databricksService.getDatabricksEnvironment();
      if (envInfo.databricks_host) {
        setWorkspaceUrlFromBackend(envInfo.databricks_host);
      }
    } catch (error) {
      console.error('Error fetching Databricks environment:', error);
    }

    const savedConfig = await databricksService.getDatabricksConfig();
    if (!savedConfig) return;
    setConfig(savedConfig);
    // Check token status if Databricks is enabled
    if (savedConfig.enabled) {
      const status = await databricksService.checkPersonalTokenRequired();
      setTokenStatus(status);
    }

    // Sync tool state on load
    await syncKnowledgeToolOnLoad(savedConfig);
  } catch (error) {
    console.error('Error loading configuration:', error);
  }
}

/** The Snackbar message state. */
function useNotification() {
  const [notification, setNotification] = useState<DatabricksNotification>({
    open: false,
    message: '',
    severity: 'success',
  });
  const notify = (message: string, severity: DatabricksNotification['severity']) =>
    setNotification({ open: true, message, severity });
  const handleCloseNotification = () => {
    setNotification({ ...notification, open: false });
  };
  return { notification, notify, handleCloseNotification };
}

/** Workspace connection check (the "Check Connection" button). */
function useConnectionCheck(notify: ReturnType<typeof useNotification>['notify']) {
  const [connectionStatus, setConnectionStatus] = useState<DatabricksConnectionStatus | null>(null);
  const [checkingConnection, setCheckingConnection] = useState(false);

  const handleCheckConnection = async () => {
    setCheckingConnection(true);
    try {
      const databricksService = DatabricksService.getInstance();
      const status = await databricksService.checkDatabricksConnection();
      setConnectionStatus(status);
    } catch (error) {
      console.error('Error checking connection:', error);
      notify(error instanceof Error ? error.message : 'Failed to check Databricks connection', 'error');
    } finally {
      setCheckingConnection(false);
    }
  };

  return { connectionStatus, checkingConnection, handleCheckConnection };
}

interface SaveDeps {
  config: DatabricksConfig;
  setConfig: Setter<DatabricksConfig>;
  setTokenStatus: Setter<DatabricksTokenStatus | null>;
  workspaceUrlFromBackend: string;
  isMemoryBackendConfigured: boolean;
}

/** Save the config, then sync the knowledge tool, the knowledge store, listeners and the token status. */
async function saveDatabricksConfig({
  config,
  setConfig,
  setTokenStatus,
  workspaceUrlFromBackend,
  isMemoryBackendConfigured,
}: SaveDeps) {
  const databricksService = DatabricksService.getInstance();
  // Ensure workspace_url from backend environment is included in the config
  const configToSave = {
    ...config,
    workspace_url: workspaceUrlFromBackend || config.workspace_url
  };
  const savedConfig = await databricksService.setDatabricksConfig(configToSave);
  setConfig(savedConfig);

  // Sync DatabricksKnowledgeSearchTool enabled state with knowledge_volume_enabled
  try {
    await syncKnowledgeSearchTool(
      () => knowledgeToolWanted(savedConfig, isMemoryBackendConfigured),
      (enabled) => `DatabricksKnowledgeSearchTool ${enabled ? 'enabled' : 'disabled'} based on knowledge volume configuration`,
    );
  } catch (toolError) {
    console.error('Failed to sync DatabricksKnowledgeSearchTool state:', toolError);
    // Don't fail the entire save operation if tool sync fails
  }

  // Refresh knowledge configuration store
  const { refreshConfiguration } = useKnowledgeConfigStore.getState();
  refreshConfiguration();

  // Dispatch event to notify other components about configuration change
  window.dispatchEvent(new CustomEvent('databricks-config-updated', {
    detail: { config: savedConfig }
  }));

  // Check token status after saving if Databricks is enabled
  if (savedConfig.enabled) {
    const status = await databricksService.checkPersonalTokenRequired();
    setTokenStatus(status);
  } else {
    setTokenStatus(null);
  }
}

/** Ask whether a personal token is needed once Databricks is switched on. */
async function refreshTokenStatus(enabled: boolean, setTokenStatus: Setter<DatabricksTokenStatus | null>) {
  // Check token status when enabling Databricks
  if (!enabled) {
    setTokenStatus(null);
    return;
  }
  try {
    const databricksService = DatabricksService.getInstance();
    const status = await databricksService.checkPersonalTokenRequired();
    setTokenStatus(status);
  } catch (error) {
    console.error('Error checking token status:', error);
  }
}

/** All state and actions of the Databricks settings page. */
export function useDatabricksConfiguration(onSaved?: () => void) {
  const { t } = useTranslation();
  const [config, setConfig] = useState<DatabricksConfig>(DEFAULT_DATABRICKS_CONFIG);
  const [loading, setLoading] = useState(false);
  const [initialLoading, setInitialLoading] = useState(true);
  const [tokenStatus, setTokenStatus] = useState<DatabricksTokenStatus | null>(null);
  const { notification, notify, handleCloseNotification } = useNotification();
  const connection = useConnectionCheck(notify);
  const [isMemoryBackendConfigured, setIsMemoryBackendConfigured] = useState<boolean>(false);
  const [memoryBackendType, setMemoryBackendType] = useState<MemoryBackendType | null>(null);
  const [workspaceUrlFromBackend, setWorkspaceUrlFromBackend] = useState<string>('');

  useEffect(() => {
    Promise.all([
      loadDatabricksConfig({ setConfig, setTokenStatus, setWorkspaceUrlFromBackend }),
      checkMemoryBackendConfig({ setIsMemoryBackendConfigured, setMemoryBackendType }),
    ]).finally(() => setInitialLoading(false));
  }, []);

  const handleSaveConfig = async () => {
    const emptyFields = missingRequiredFields(config);
    if (emptyFields.length > 0) {
      notify(`Please fill in all required fields: ${emptyFields.join(', ')}`, 'error');
      return;
    }

    setLoading(true);
    try {
      const deps = { config, setConfig, setTokenStatus, workspaceUrlFromBackend, isMemoryBackendConfigured };
      await saveDatabricksConfig(deps);
      notify(t('configuration.databricks.saved', { defaultValue: 'Databricks configuration saved successfully' }), 'success');
      if (onSaved) {
        onSaved();
      }
    } catch (error) {
      console.error('Error saving Databricks configuration:', error);
      notify(error instanceof Error ? error.message : 'Failed to save Databricks configuration', 'error');
    } finally {
      setLoading(false);
    }
  };

  return {
    t, config, setConfig, loading, initialLoading, tokenStatus, notification, handleCloseNotification,
    ...connection, isMemoryBackendConfigured, memoryBackendType, workspaceUrlFromBackend, handleSaveConfig,
    handleInputChange: (field: keyof DatabricksConfig) => (event: React.ChangeEvent<HTMLInputElement>) => {
      setConfig(prev => ({ ...prev, [field]: event.target.value }));
    },
    handleDatabricksToggle: async (event: React.ChangeEvent<HTMLInputElement>) => {
      const newEnabled = event.target.checked;
      setConfig(prev => ({ ...prev, enabled: newEnabled }));
      await refreshTokenStatus(newEnabled, setTokenStatus);
    },
    handleAiGatewayToggle: async (event: React.ChangeEvent<HTMLInputElement>) => {
      const newEnabled = event.target.checked;
      // Optimistically update UI state
      setConfig(prev => ({ ...prev, ai_gateway_enabled: newEnabled }));
      await persistAiGateway(newEnabled, () => notify(t('configuration.databricks.aiGateway.saveFirst', { defaultValue: 'Please save Databricks settings first to persist the AI Gateway setting.' }), 'error'));
    },
  };
}

/**
 * Persist the AI Gateway flag immediately (it does not need the full config
 * payload), mirroring the MLflow toggle — otherwise the flag is lost unless the
 * user also clicks the main Save button.
 */
async function persistAiGateway(enabled: boolean, onNoConfigYet: () => void) {
  try {
    await apiClient.post('/databricks/ai-gateway-status', { enabled });
  } catch (error) {
    const axErr = error as AxiosError;
    // No Databricks config yet → backend returns 404; prompt to save main config.
    if (axErr?.response?.status === 404) {
      onNoConfigYet();
    } else {
      console.error('Failed to persist AI Gateway toggle:', error);
    }
  }
}

export type DatabricksConfigurationState = ReturnType<typeof useDatabricksConfiguration>;
