/** Format a duration in ms as "2.93s" (>=1s) or "640ms". */
export function formatDurationMs(durationMs: number | undefined): string | null {
  if (typeof durationMs !== 'number') return null;
  return durationMs >= 1000
    ? `${(durationMs / 1000).toFixed(2)}s`
    : `${Math.round(durationMs)}ms`;
}
