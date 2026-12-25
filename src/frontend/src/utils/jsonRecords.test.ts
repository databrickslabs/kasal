import { describe, expect, it } from 'vitest';
import { asRecord, asRecordArray } from './jsonRecords';

describe('jsonRecords', () => {
  it('keeps objects and empties everything else', () => {
    expect(asRecord({ a: 1 })).toEqual({ a: 1 });
    expect(asRecord(null)).toEqual({});
    expect(asRecord([1])).toEqual({});
    expect(asRecord('text')).toEqual({});
  });

  it('turns a list into records and treats a non-list as empty', () => {
    expect(asRecordArray([{ id: 'a' }, 'bad', null])).toEqual([{ id: 'a' }, {}, {}]);
    expect(asRecordArray({ id: 'a' })).toEqual([]);
    expect(asRecordArray(undefined)).toEqual([]);
  });
});
