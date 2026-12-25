import apiClient from '../../../../shared/api/client';

/**
 * Fetches a CI/CD YAML bundle ZIP from the backend and saves it to the user's disk.
 * Errors propagate to the caller.
 */
export async function downloadCicdBundle(
  url: string,
  name: string,
  type: string,
  serializedSpace?: string
): Promise<void> {
  // For Genie spaces: use POST so we can pass serialized_space in the body.
  // The Databricks GET endpoint does not return the space config, so without
  // serialized_space the YAML files would be empty.
  const response = (type === 'genie_space' && serializedSpace)
    ? await apiClient.post(url, { serialized_space: serializedSpace }, { responseType: 'blob' })
    : await apiClient.get(url, { responseType: 'blob' });
  const blob = new Blob([response.data as BlobPart], { type: 'application/zip' });
  const objectUrl = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = objectUrl;
  const safeName = name.replace(/[^a-z0-9]/gi, '_').toLowerCase();
  const suffix = type === 'genie_space' ? 'genie_space' : 'dashboard';
  link.download = `${safeName}_${suffix}.zip`;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(objectUrl);
}
