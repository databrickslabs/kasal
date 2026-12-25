import { useCallback, useState } from 'react';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { LakebaseBackendChoice } from './databaseManagementTypes';
import { disableLakebaseFlow, fetchInstanceStatus, loadConfigFlow, saveConfigFlow } from './lakebaseConnectionFlows';

/**
 * Lakebase connection state: the backend selection, the stored config, the
 * instance status check, and the disable-Lakebase flow.
 */
export function useLakebaseConnection(reloadDatabaseInfo: () => Promise<void>) {
  const { lakebaseConfig, setLakebaseConfig, setCheckingInstance, setLoading, setError, setSuccess } = useDatabaseStore();

  const [configLoaded, setConfigLoaded] = useState(false);
  const [lakebaseBackend, setLakebaseBackend] = useState<LakebaseBackendChoice>('disabled');
  const [disableConfirmDialog, setDisableConfirmDialog] = useState(false);

  const checkLakebaseInstance = useCallback(
    (instanceName: string) => fetchInstanceStatus(instanceName, { setCheckingInstance, setLakebaseConfig }),
    [setCheckingInstance, setLakebaseConfig],
  );

  const loadLakebaseConfig = useCallback(
    () => loadConfigFlow({ setCheckingInstance, setLakebaseConfig, setLakebaseBackend, setConfigLoaded, checkInstance: checkLakebaseInstance }),
    [setLakebaseConfig, setCheckingInstance, checkLakebaseInstance],
  );

  const saveLakebaseConfig = () =>
    saveConfigFlow(lakebaseConfig, lakebaseBackend === 'lakebase', { setLoading, setError, setSuccess, setLakebaseConfig });

  // Selecting "Databricks Lakebase" just expands the configuration form.
  // Actual enabling happens when the user connects to or creates an instance.
  const selectBackend = (newValue: LakebaseBackendChoice) => {
    // If switching to disabled, show confirmation dialog
    if (newValue === 'disabled' && lakebaseBackend === 'lakebase') {
      setDisableConfirmDialog(true);
      return;
    }

    setLakebaseBackend(newValue);
    setError(null);
    setSuccess(null);
  };

  const confirmDisableLakebase = () => {
    setDisableConfirmDialog(false);

    // Proceed with disabling Lakebase
    setLakebaseBackend('disabled');
    setLakebaseConfig({ enabled: false });

    return disableLakebaseFlow(lakebaseConfig, {
      setLoading, setError, setSuccess, setLakebaseBackend, setLakebaseConfig, reloadDatabaseInfo,
    });
  };

  return {
    configLoaded,
    backend: lakebaseBackend,
    selectBackend,
    disableDialogOpen: disableConfirmDialog,
    setDisableDialogOpen: setDisableConfirmDialog,
    confirmDisableLakebase,
    checkInstance: checkLakebaseInstance,
    loadConfig: loadLakebaseConfig,
    saveConfig: saveLakebaseConfig,
  };
}

export type LakebaseConnection = ReturnType<typeof useLakebaseConnection>;
