import { describe, it, expect } from 'vitest';
import {
  countAppliedFields,
  countSuffix,
  fieldCount,
  filterBySearch,
  mergeJsonConfig,
  parseJsonList
} from './genieSpaceModel';

describe('parseJsonList', () => {
  it('parses a JSON list and falls back to [] when unset or invalid', () => {
    expect(parseJsonList('[{"sql":"x"}]')).toEqual([{ sql: 'x' }]);
    expect(parseJsonList(undefined)).toEqual([]);
    expect(parseJsonList('')).toEqual([]);
    expect(parseJsonList('{bad')).toEqual([]);
  });
});

describe('mergeJsonConfig', () => {
  it('applies only known, non-empty string keys', () => {
    const merged = mergeJsonConfig(
      { space_title: 'Old', catalog: 'keep' },
      { space_title: 'New', catalog: '', schema_name: 3, unknown_key: 'x', sample_questions: 'q' },
    );
    expect(merged).toEqual({ space_title: 'New', catalog: 'keep', sample_questions: 'q' });
  });

  it('throws on a non-object document, like the original `in` checks', () => {
    expect(() => mergeJsonConfig({}, 5 as unknown as Record<string, unknown>)).toThrow(TypeError);
  });
});

describe('countAppliedFields', () => {
  it('counts known string keys, empty strings included', () => {
    expect(countAppliedFields({ space_title: 'a', catalog: '', schema_name: 1, other: 'x' })).toBe(2);
  });
});

describe('labels and search', () => {
  it.each([[0, '0 fields'], [1, '1 field'], [2, '2 fields']])('fieldCount(%i)', (n, expected) => {
    expect(fieldCount(n)).toBe(expected);
  });

  it.each([[0, ' (optional)'], [3, ' (3)']])('countSuffix(%i)', (n, expected) => {
    expect(countSuffix(n)).toBe(expected);
  });

  it('filters case-insensitively and returns everything for an empty search', () => {
    const options = ['Alpha', 'beta', 'ALPINE'];
    expect(filterBySearch(options, 'alp')).toEqual(['Alpha', 'ALPINE']);
    expect(filterBySearch(options, '')).toBe(options);
  });
});
