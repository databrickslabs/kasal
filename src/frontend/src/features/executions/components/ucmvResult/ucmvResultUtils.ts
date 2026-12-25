/** Pure helpers behind the UC Metric View result viewer. */
import yaml from 'js-yaml';
import type { ReviewAnnotation } from '../NonTranspiledPanel';
import type { MetricViewDef, UCMVResult, UCMVStats } from '../ucmvResultTypes';

/** A view's YAML parsed as a metric view, or null when empty or invalid. */
export const parseMetricView = (yamlText: string): MetricViewDef | null => {
  if (!yamlText) return null;
  try {
    return yaml.load(yamlText) as MetricViewDef;
  } catch {
    return null;
  }
};

/** Per-view stats or global stats */
export const statsForView = (stats: UCMVResult['stats'], selected: string): UCMVStats | null => {
  if (!stats) return null;
  const s = stats as Record<string, UCMVStats>;
  if (s[selected]) return s[selected];
  if ('total_measures_translated' in stats || 'coverage_pct' in stats) {
    return stats as UCMVStats;
  }
  return null;
};

export interface AggregateStats {
  totalMeasures: number;
  totalDims: number;
  activeViews: number;
}

/** Aggregate stats for header: measures and dimensions over the views not removed. */
export const aggregateViewStats = (
  viewNames: string[],
  yamlByView: Record<string, string>,
  editingYaml: Record<string, string>,
  removedViews: Set<string>,
): AggregateStats => {
  let totalMeasures = 0;
  let totalDims = 0;
  const activeViews = viewNames.filter((n) => !removedViews.has(n));
  for (const name of activeViews) {
    const raw = editingYaml[name] ?? yamlByView[name];
    if (!raw) continue;
    try {
      const p = yaml.load(raw) as MetricViewDef;
      totalMeasures += p?.measures?.length ?? 0;
      totalDims += p?.dimensions?.length ?? 0;
    } catch {
      // skip
    }
  }
  return { totalMeasures, totalDims, activeViews: activeViews.length };
};

/** The full result with YAML edits applied and removed views dropped (with their SQL and stats). */
export const applyViewEdits = (
  result: UCMVResult,
  viewNames: string[],
  edits: Record<string, string>,
  removed: Set<string>,
): UCMVResult => {
  const newYaml: Record<string, string> = {};
  const newSql: Record<string, string> = {};
  const newStats: Record<string, UCMVStats> = {};
  for (const name of viewNames) {
    if (removed.has(name)) continue;
    newYaml[name] = edits[name] ?? result.yaml[name];
    if (result.sql[name]) newSql[name] = result.sql[name];
    const s = result.stats as Record<string, UCMVStats>;
    if (s[name]) newStats[name] = s[name];
  }
  return { ...result, yaml: newYaml, sql: newSql, stats: newStats };
};

/** The review annotations worth persisting: those with a status or a non-blank note. */
export const persistableReview = (
  annotations: Record<string, ReviewAnnotation>,
): Record<string, ReviewAnnotation> => {
  const persist: Record<string, ReviewAnnotation> = {};
  for (const [k, v] of Object.entries(annotations)) {
    if (v && (v.status || (v.note && v.note.trim()))) persist[k] = v;
  }
  return persist;
};

/** A copy of `record` without `key`. */
export const withoutKey = <T,>(record: Record<string, T>, key: string): Record<string, T> => {
  const next = { ...record };
  delete next[key];
  return next;
};

type ScopeGaps = { kept_but_not_translated: number; translated_but_dropped: number } | undefined;

/** The "Download Scope" tooltip, with the gap counts when the run has them. */
export const scopeTooltip = (scopeGaps: ScopeGaps): string =>
  'Download the scope table: every measure, table and column with a decision ' +
  '(keep / snapshot / fold / genie / drop) from what a report viewer can reach' +
  (scopeGaps
    ? ` — ${scopeGaps.kept_but_not_translated} kept but not translated, ` +
      `${scopeGaps.translated_but_dropped} translated but not reachable`
    : '');

/** Validation chip colour: error, success when it ran, neutral when skipped. */
export const validationChipColor = (status: string): 'error' | 'success' | 'default' => {
  if (status === 'error') return 'error';
  return status === 'ran' ? 'success' : 'default';
};

/** "Source layer (1 view)" / "Source layer (3 views)". */
export const sourceLayerTitle = (count: number): string =>
  `Source layer (${count} view${count !== 1 ? 's' : ''})`;

/** True when the record has at least one key. */
export const hasEntries = (record: Record<string, unknown> | null | undefined): boolean =>
  !!record && Object.keys(record).length > 0;

/** True when the value is a non-empty array. */
export const isNonEmptyArray = (value: unknown): value is unknown[] =>
  Array.isArray(value) && value.length > 0;
