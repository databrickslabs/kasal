import { apiClient } from '../../../../shared/api/client';
import { useDatabaseStore } from '../../../../store/databaseStore';
import type { DatabaseInfo } from '../DatabaseOverview';

/** Loads the database summary into the shared store. */
export function useDatabaseInfo() {
  const { setDatabaseInfo, setLoading, setError } = useDatabaseStore();

  const loadDatabaseInfo = async () => {
    try {
      setLoading(true);
      setDatabaseInfo(null);
      const response = await apiClient.get<DatabaseInfo>('/database-management/info');
      setDatabaseInfo(response.data);
    } catch (err) {
      setError('Failed to load database information');
      console.error(err);
    } finally {
      setLoading(false);
    }
  };

  return { loadDatabaseInfo };
}
