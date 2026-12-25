import { useCallback, useState } from 'react';
import type { Run } from '../../../../types/execution/run';
import { DatabricksVolumeInfo, detectDatabricksVolume } from './databricksVolume';

/** The Databricks volume a run writes to, looked up on demand for the footer link. */
export function useDatabricksVolumeLookup(run: Run | undefined) {
  const [volumeInfo, setVolumeInfo] = useState<DatabricksVolumeInfo | null>(null);

  // Look up the Databricks volume the run writes to and remember it for the footer link
  const checkVolume = useCallback(async () => {
    const info = await detectDatabricksVolume(run);
    if (info) setVolumeInfo(info);
  }, [run]);

  return { volumeInfo, checkVolume };
}
