import { describe, expect, it } from 'vitest';
import type { MemoryRecord } from '../memoryData';
import {
  type RecordFilters,
  backendChipColor,
  backendChipLabel,
  deleteSuccessMessage,
  expansionKey,
  filterAndSortRecords,
  hasActiveFilters,
  importanceRangeHint,
  recordCardFacts,
  runOptionLabel,
  toggleSetMember,
} from './recordsBrowserModel';

const rec = (over: Partial<MemoryRecord>): MemoryRecord => ({
  id: 'r',
  content: 'plain body',
  scope: '/_crew_abcdef123456/agent/Analyst/task1',
  categories: ['Pricing'],
  importance: 0.5,
  private: false,
  metadata: {},
  created_at: '2026-12-01T00:00:00Z',
  last_accessed: null,
  ...over,
});

const allFilters = (over: Partial<RecordFilters> = {}): RecordFilters => ({
  search: '',
  selectedAgents: new Set(),
  selectedCategories: new Set(),
  importanceRange: [0, 1],
  ...over,
});

describe('filterAndSortRecords', () => {
  const records = [
    rec({ id: 'a', importance: 0.2, created_at: '2026-12-01T00:00:00Z' }),
    rec({ id: 'b', importance: 0.9, created_at: '2026-12-02T00:00:00Z', content: 'Energy outlook' }),
    rec({ id: 'c', importance: 0.9, created_at: '2026-12-03T00:00:00Z', scope: '/crew/x/agent/Writer/t' }),
  ];

  it('sorts by importance then most recent first', () => {
    expect(filterAndSortRecords(records, allFilters()).map((r) => r.id)).toEqual(['c', 'b', 'a']);
  });

  it('applies the importance range inclusively', () => {
    const ids = filterAndSortRecords(records, allFilters({ importanceRange: [0.5, 1] })).map((r) => r.id);
    expect(ids).toEqual(['c', 'b']);
  });

  it('narrows by agent and matches search case-insensitively across content, scope and categories', () => {
    const byAgent = filterAndSortRecords(records, allFilters({ selectedAgents: new Set(['Writer']) }));
    expect(byAgent.map((r) => r.id)).toEqual(['c']);
    const bySearch = filterAndSortRecords(records, allFilters({ search: '  ENERGY ' }));
    expect(bySearch.map((r) => r.id)).toEqual(['b']);
  });

  it('requires every pinned concept to be present', () => {
    const tagged = [
      rec({ id: 'p', categories: ['Energy Markets', 'Risk'] }),
      rec({ id: 'q', categories: ['Risk'] }),
    ];
    const ids = filterAndSortRecords(
      tagged,
      allFilters({ selectedCategories: new Set(['energy-markets', 'risk']) }),
    ).map((r) => r.id);
    expect(ids).toEqual(['p']);
  });
});

describe('small helpers', () => {
  it('toggles a set member without mutating the previous set', () => {
    const prev = new Set(['a']);
    const added = toggleSetMember(prev, 'b');
    expect([...added]).toEqual(['a', 'b']);
    expect([...toggleSetMember(added, 'a')]).toEqual(['b']);
    expect([...prev]).toEqual(['a']);
  });

  it('keys expansion by record id, falling back to the index', () => {
    expect(expansionKey(rec({ id: 'x' }), 3)).toBe('x');
    expect(expansionKey(rec({ id: null }), 3)).toBe('idx-3');
  });

  it('reports active filters only when something differs from the default', () => {
    expect(hasActiveFilters(allFilters())).toBe(false);
    expect(hasActiveFilters(allFilters({ search: 'x' }))).toBe(true);
    expect(hasActiveFilters(allFilters({ importanceRange: [0, 0.9] }))).toBe(true);
  });

  it('labels the backend chip and the delete toast', () => {
    expect(backendChipLabel('default')).toBe('Local (SQLite)');
    expect(backendChipLabel('')).toBe('…');
    expect(backendChipColor('lakebase')).toBe('success');
    expect(backendChipColor('databricks')).toBe('primary');
    expect(deleteSuccessMessage(1)).toBe('Deleted 1 local memory store.');
    expect(deleteSuccessMessage(0)).toBe('No memory stores were found to delete.');
  });

  it('labels run options with the latest marker and a fallback name', () => {
    const run = { job_id: 'abcdef123456', run_name: null, created_at: null } as never;
    expect(runOptionLabel(run, 'abcdef123456')).toMatch(/^Latest · Run abcdef12 · /);
    expect(runOptionLabel(run, 'other')).toMatch(/^Run abcdef12 · /);
  });

  it('derives the agent, crew and sub-scope of a card', () => {
    const facts = recordCardFacts(rec({ scope: '/_crew_abcdef123456/agent/Analyst/task1/step' }));
    expect(facts).toEqual({ agent: 'Analyst', crew: 'abcdef123456', subScope: '/task1/step' });
    expect(recordCardFacts(rec({ scope: '/_crew_x' })).subScope).toBe('');
  });

  it('shows the min–max importance hint', () => {
    expect(importanceRangeHint([rec({ importance: 0.25 }), rec({ importance: 0.75 })])).toBe(
      'Range 0.25 – 0.75',
    );
  });
});
