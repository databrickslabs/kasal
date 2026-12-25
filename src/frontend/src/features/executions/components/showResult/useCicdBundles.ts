import { useCallback, useMemo, useState } from 'react';
import type { ResultValue } from '../../../../types/execution/result';
import { CicdArtifact, findCicdArtifacts } from './cicdArtifacts';
import { downloadCicdBundle } from './downloadCicdBundle';

/** CI/CD export artifacts found in a result, and a download for each one. */
export function useCicdBundles(result: Record<string, ResultValue>) {
  const [isCicdDownloading, setIsCicdDownloading] = useState(false);

  // Detect CI/CD export artifacts anywhere in the result tree.
  const cicdArtifacts = useMemo(() => findCicdArtifacts(result), [result]);

  // Download a CI/CD YAML bundle ZIP from the backend.
  const downloadCicdArtifact = useCallback(async (artifact: CicdArtifact) => {
    setIsCicdDownloading(true);
    try {
      await downloadCicdBundle(artifact.url, artifact.name, artifact.type, artifact.serializedSpace);
    } catch (err) {
      console.error('[ShowResult] CI/CD bundle download failed:', err);
    } finally {
      setIsCicdDownloading(false);
    }
  }, []);

  return { cicdArtifacts, isCicdDownloading, downloadCicdArtifact };
}
