import { describe, expect, it } from 'vitest';
import type { Group, GroupUser } from '../../../../api/groups/GroupService';
import {
  assignResultNotification,
  computeMemberEmailsToAdd,
  countTotalMembers,
  duplicateNameFor,
  filterTeamspaces,
  getRoleColor,
  getRoleDescription,
  hasInvalidMemberEmail,
} from './groupManagementModel';

const group = (id: string, name: string, user_count?: number) =>
  ({ id, name, user_count, status: 'active', created_at: '2024-01-01' }) as unknown as Group;

const member = (email: string) => ({ id: email, email, role: 'operator' }) as unknown as GroupUser;

describe('getRoleColor / getRoleDescription', () => {
  it.each([
    ['admin', 'error', 'Full system control'],
    ['editor', 'default', 'Can build and modify workflows'],
    ['operator', 'default', 'Can execute workflows and monitor'],
    ['manager', 'warning', 'Standard access'],
    ['user', 'primary', 'Standard access'],
    ['viewer', 'default', 'Standard access'],
  ])('maps %s to colour %s', (role, color, description) => {
    expect(getRoleColor(role)).toBe(color);
    expect(getRoleDescription(role)).toBe(description);
  });
});

describe('filterTeamspaces and countTotalMembers', () => {
  const groups = [group('1', 'Product Team', 3), group('2', 'Marketing'), group('3', 'engineering', 4)];

  it('filters by case-insensitive name substring', () => {
    expect(filterTeamspaces(groups, 'TEAM').map(g => g.id)).toEqual(['1']);
    expect(filterTeamspaces(groups, '').map(g => g.id)).toEqual(['1', '2', '3']);
  });

  it('sums user counts, treating missing counts as zero', () => {
    expect(countTotalMembers(groups)).toBe(7);
    expect(countTotalMembers([])).toBe(0);
  });
});

describe('computeMemberEmailsToAdd', () => {
  it('merges chips and the typed address, dedupes, and drops existing members', () => {
    const emails = computeMemberEmailsToAdd(
      ['a@x.io', 'b@x.io'],
      '  b@x.io ',
      [member('b@x.io')],
    );
    expect(emails).toEqual(['a@x.io']);
  });

  it('ignores a blank typed address', () => {
    expect(computeMemberEmailsToAdd([], '   ', [])).toEqual([]);
  });
});

describe('hasInvalidMemberEmail', () => {
  it('flags any address that is not user@host', () => {
    expect(hasInvalidMemberEmail(['ok@example.com'])).toBe(false);
    expect(hasInvalidMemberEmail(['ok@example.com', 'nope'])).toBe(true);
    expect(hasInvalidMemberEmail(['two words@x.io'])).toBe(true);
  });
});

describe('duplicateNameFor', () => {
  it('appends copy and truncates the source name to 75 characters', () => {
    expect(duplicateNameFor(group('1', 'Short'))).toBe('Short copy');
    expect(duplicateNameFor(group('1', 'x'.repeat(100)))).toBe(`${'x'.repeat(75)} copy`);
  });
});

describe('assignResultNotification', () => {
  it('reports full success with a pluralised count', () => {
    expect(assignResultNotification(1, 0)).toEqual({ message: '1 member added successfully', severity: 'success' });
    expect(assignResultNotification(2, 0)).toEqual({ message: '2 members added successfully', severity: 'success' });
  });

  it('reports total failure', () => {
    expect(assignResultNotification(0, 3)).toEqual({ message: 'Failed to add any members', severity: 'error' });
  });

  it('reports partial success as a warning', () => {
    expect(assignResultNotification(2, 1)).toEqual({ message: '2 members added, 1 failed', severity: 'warning' });
  });
});
