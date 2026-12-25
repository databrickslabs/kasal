/**
 * Returns a shallow copy of `obj` without the listed keys. Use it where a
 * destructuring rest would leave an unused variable behind just to drop a key.
 */
export function omitKeys<T extends object, K extends keyof T>(obj: T, keys: readonly K[]): Omit<T, K> {
  const copy: Partial<T> = { ...obj };
  for (const key of keys) {
    delete copy[key];
  }
  return copy as Omit<T, K>;
}
