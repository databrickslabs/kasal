import { describe, it, expect } from 'vitest';
import { copyDefinedFields } from './crewConfigShared';

describe('copyDefinedFields', () => {
  it('copies listed fields that are set, including falsy values, and skips null/undefined', () => {
    const target: Record<string, unknown> = { keep: 1 };
    copyDefinedFields(
      target,
      { a: 0, b: false, c: '', d: null, e: undefined, unlisted: 'x' },
      ['a', 'b', 'c', 'd', 'e', 'missing'],
    );
    expect(target).toEqual({ keep: 1, a: 0, b: false, c: '' });
  });
});
