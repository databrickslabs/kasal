

/**
 * Approximate size of a value's body: string length, or the length of its JSON
 * text. Characters stand in for bytes; the difference is small for the
 * YAML/markdown/JSON these bodies hold.
 */
export function bodyChars(value: unknown): number {
  if (value == null) return 0;
  if (typeof value === 'string') return value.length;
  try {
    return JSON.stringify(value)?.length ?? 0;
  } catch {
    return 0;
  }
}
