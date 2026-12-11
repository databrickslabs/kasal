/** Finding the Dashboard Creator's coverage report (`coverage_report`) in a run result. */

export interface DashboardCoverage {
  name: string;
  markdown: string;
}

/** Every Dashboard Creator output in the result tree that carries a coverage
 *  report. Tool outputs are often JSON strings, so those are parsed too. */
export const findDashboardCoverage = (result: unknown): DashboardCoverage[] => {
  const found: DashboardCoverage[] = [];
  const seen = new Set<string>();

  const search = (obj: unknown) => {
    if (!obj) return;
    if (typeof obj === 'string') {
      if (obj.trimStart().startsWith('{')) {
        try { search(JSON.parse(obj)); } catch { /* not JSON */ }
      }
      return;
    }
    if (typeof obj !== 'object') return;
    if (Array.isArray(obj)) { obj.forEach(search); return; }
    const o = obj as Record<string, unknown>;
    const markdown = o.coverage_report;
    if (typeof markdown === 'string' && markdown.trim() && typeof o.dashboard_id === 'string') {
      if (!seen.has(o.dashboard_id)) {
        seen.add(o.dashboard_id);
        const name = typeof o.display_name === 'string' && o.display_name ? o.display_name : 'dashboard';
        found.push({ name, markdown });
      }
      return;
    }
    Object.values(o).forEach(search);
  };

  search(result);
  return found;
};

export const coverageFileName = (name: string): string =>
  `${name.replace(/[^a-z0-9]/gi, '_').toLowerCase()}_dashboard_coverage.md`;
