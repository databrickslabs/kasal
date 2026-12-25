import { useState } from 'react';
import { APIKeysService } from '../../../../api/config/APIKeysService';

/** Where backups live (catalog, schema, volume), and whether an API key is set to use them. */
export function useBackupLocation() {
  const [catalog, setCatalog] = useState('users');
  const [schema, setSchema] = useState('default');
  const [volumeName, setVolumeName] = useState('kasal_backups');
  const [hasDatabricksApiKey, setHasDatabricksApiKey] = useState(false);

  const checkDatabricksApiKey = async () => {
    try {
      const apiKeysService = APIKeysService.getInstance();
      const keys = await apiKeysService.getAPIKeys();
      const databricksKey = keys.find(k => k.name === 'DATABRICKS_API_KEY');
      setHasDatabricksApiKey(!!databricksKey && !!databricksKey.value);
    } catch (error) {
      console.error('Failed to check DATABRICKS_API_KEY:', error);
      setHasDatabricksApiKey(false);
    }
  };

  return {
    catalog,
    setCatalog,
    schema,
    setSchema,
    volumeName,
    setVolumeName,
    hasDatabricksApiKey,
    checkDatabricksApiKey,
  };
}

export type BackupLocation = ReturnType<typeof useBackupLocation>;
