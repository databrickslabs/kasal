/** Browser downloads offered by the UC Metric View result viewer. */

/** Save `content` as a file named `filename`. */
const downloadText = (content: string, mime: string, filename: string) => {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
};

/**
 * Save each non-blank entry as its OWN file, ~150ms apart, because browsers
 * throttle/deny rapid back-to-back programmatic downloads.
 */
const downloadEachStaggered = (
  entries: ReadonlyArray<readonly [string, string]>,
  mime: string,
  filenameFor: (name: string) => string,
) => {
  entries
    .filter(([, v]) => v && v.trim())
    .forEach(([name, content], idx) => {
      setTimeout(() => downloadText(content, mime, filenameFor(name)), idx * 150);
    });
};

const YAML_MIME = 'text/yaml;charset=utf-8';

/** Download a single YAML file */
export const downloadViewYaml = (tableName: string, yamlContent: string | undefined) => {
  if (!yamlContent) return;
  downloadText(yamlContent, YAML_MIME, `${tableName}_uc_metric_view.yml`);
};

/** Download each metric view YAML as its OWN .yml file (one per fact table) so each can be deployed independently. */
export const downloadAllYamls = (viewNames: string[], yamlByView: Record<string, string>) =>
  downloadEachStaggered(
    viewNames.map((name) => [name, yamlByView[name]] as const),
    YAML_MIME,
    (name) => `${name}_uc_metric_view.yml`,
  );

/** Download each deploy SQL as its OWN .sql file (one per fact table), staggered. */
export const downloadAllSql = (viewNames: string[], sqlByView: Record<string, string>) =>
  downloadEachStaggered(
    viewNames.map((name) => [name, sqlByView[name]] as const),
    'text/sql;charset=utf-8',
    (name) => `${name}_deploy_metric_view.sql`,
  );

/** Download each view's PBI<->UCMV reconciliation mapping draft as its OWN .mapping_candidates.yml file. */
export const downloadAllMappings = (mapping: Record<string, string> | undefined) =>
  downloadEachStaggered(Object.entries(mapping || {}), YAML_MIME, (name) => `${name}.mapping_candidates.yml`);

/** Download raw JSON (original DAX measures or original M-Query) as a file */
export const downloadJson = (data: unknown[], filename: string) =>
  downloadText(JSON.stringify(data, null, 2), 'application/json;charset=utf-8', filename);

/** The report's scope table (which measures/tables/columns a viewer can reach) as one CSV. */
export const downloadScopeCsv = (scopeCsv: string) =>
  downloadText(scopeCsv, 'text/csv;charset=utf-8', 'scope.csv');
