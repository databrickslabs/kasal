

/**
 * Inline input-variables prompt, rendered IN the chat flow (same style as the
 * Genie space selection on crew cards) — replaces the old modal dialog. The
 * crew run is parked until the user fills the placeholders and hits Run.
 */

const SENSITIVE_PATTERNS = [
  /secret/i,
  /password/i,
  /passwd/i,
  /token/i,
  /api[_-]?key/i,
  /credential/i,
  /private[_-]?key/i,
  /access[_-]?key/i,
];

export function isSensitive(name: string): boolean {
  return SENSITIVE_PATTERNS.some((p) => p.test(name));
}
