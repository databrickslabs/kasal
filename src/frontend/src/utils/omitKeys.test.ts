import { describe, expect, it } from 'vitest';
import { omitKeys } from './omitKeys';

describe('omitKeys', () => {
  it('returns a copy without the listed keys and leaves the source intact', () => {
    const source = { id: 1, name: 'a', flowId: 'f' };
    const result = omitKeys(source, ['flowId']);
    expect(result).toEqual({ id: 1, name: 'a' });
    expect(source).toEqual({ id: 1, name: 'a', flowId: 'f' });
  });

  it('returns every key when none are listed', () => {
    expect(omitKeys({ a: 1, b: 2 }, [])).toEqual({ a: 1, b: 2 });
  });
});
