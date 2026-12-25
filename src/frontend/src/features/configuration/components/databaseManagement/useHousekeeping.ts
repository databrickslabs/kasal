import { useState } from 'react';
import { apiClient } from '../../../../shared/api/client';
import { isErrorWithResponse, apiErrorMessage } from '../apiErrorMessage';
import { defaultHousekeepingCutoff } from './databaseManagementModel';
import type { HousekeepingResult } from './databaseManagementTypes';

/** Data cleanup: cutoff date, the run request and its result. */
export function useHousekeeping(reloadDatabaseInfo: () => Promise<void>) {
  const [housekeepingDate, setHousekeepingDate] = useState(() => defaultHousekeepingCutoff());
  const [housekeepingLoading, setHousekeepingLoading] = useState(false);
  const [housekeepingResult, setHousekeepingResult] = useState<HousekeepingResult | null>(null);
  const [showHousekeepingConfirm, setShowHousekeepingConfirm] = useState(false);

  const runHousekeeping = async () => {
    setShowHousekeepingConfirm(false);
    setHousekeepingLoading(true);
    setHousekeepingResult(null);
    try {
      const response = await apiClient.post('/database-management/housekeeping', {
        cutoff_date: housekeepingDate,
      });
      setHousekeepingResult(response.data);
      // Refresh database info to show updated row counts
      reloadDatabaseInfo();
    } catch (err) {
      if (isErrorWithResponse(err)) {
        setHousekeepingResult({
          success: false,
          error: apiErrorMessage(err, err.message || 'Housekeeping failed'),
        });
      } else {
        setHousekeepingResult({ success: false, error: 'Housekeeping failed' });
      }
    } finally {
      setHousekeepingLoading(false);
    }
  };

  return {
    housekeepingDate,
    setHousekeepingDate,
    housekeepingLoading,
    housekeepingResult,
    setHousekeepingResult,
    showHousekeepingConfirm,
    setShowHousekeepingConfirm,
    runHousekeeping,
  };
}

export type Housekeeping = ReturnType<typeof useHousekeeping>;
