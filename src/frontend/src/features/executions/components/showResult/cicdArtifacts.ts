export interface CicdArtifact {
  url: string;
  name: string;
  type: string;
  serializedSpace?: string;
}

/**
 * Detect CI/CD export artifacts anywhere in the result tree.
 * Tools embed cicd_download_url, cicd_type, cicd_name after creating a
 * Genie Space or Lakeflow Dashboard.
 */
export function findCicdArtifacts(result: unknown): CicdArtifact[] {
  const found: CicdArtifact[] = [];
  const seen = new Set<string>();
  searchNode(result, found, seen);
  return found;
}

function searchNode(obj: unknown, found: CicdArtifact[], seen: Set<string>): void {
  // The result may be stored as a top-level JSON string — parse it first
  if (typeof obj === 'string') {
    searchJsonString(obj, found, seen);
    return;
  }
  if (typeof obj !== 'object' || obj === null) return;
  if (Array.isArray(obj)) {
    obj.forEach(item => searchNode(item, found, seen));
    return;
  }
  const o = obj as Record<string, unknown>;
  collectArtifact(o, found, seen);
  // Tool outputs are often JSON strings — searchNode parses them too
  Object.values(o).forEach(v => searchNode(v, found, seen));
}

function searchJsonString(text: string, found: CicdArtifact[], seen: Set<string>): void {
  if (!text.trimStart().startsWith('{')) return;
  try {
    searchNode(JSON.parse(text), found, seen);
  } catch { /* not JSON */ }
}

function collectArtifact(o: Record<string, unknown>, found: CicdArtifact[], seen: Set<string>): void {
  const url = o.cicd_download_url;
  if (typeof url !== 'string' || seen.has(url)) return;
  seen.add(url);
  found.push({
    url,
    name: typeof o.cicd_name === 'string' ? o.cicd_name : 'bundle',
    type: typeof o.cicd_type === 'string' ? o.cicd_type : 'bundle',
    // cicd_serialized_space carries the full Genie space config from the tool.
    // The Databricks GET endpoint does NOT return serialized_space, so we pass
    // it here to get fully-populated YAML files.
    serializedSpace: typeof o.cicd_serialized_space === 'string'
      ? o.cicd_serialized_space
      : undefined,
  });
  // Do NOT stop here — keep searching siblings like _cicd_all which
  // aggregates artifacts from parallel flow crews (e.g. Genie Space when
  // the last crew result is Dashboard Creator output).
}
