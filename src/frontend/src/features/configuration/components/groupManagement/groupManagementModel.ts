/**
 * Pure rules and labels for the Teamspaces admin screen.
 */

import type { Group, GroupUser } from '../../../../api/groups/GroupService';

export type MemberRole = 'admin' | 'editor' | 'operator';
export type NotificationSeverity = 'success' | 'error' | 'warning';
export type RoleColor = 'default' | 'primary' | 'secondary' | 'error' | 'info' | 'success' | 'warning';

export const DEFAULT_MEMBER_ROLE: MemberRole = 'operator';

export function emptyNewGroup() {
  return { name: '', description: '' };
}

export function getRoleColor(role: string): RoleColor {
  switch (role) {
    case 'admin':
      return 'error';
    case 'manager':
      return 'warning';
    case 'user':
      return 'primary';
    case 'viewer':
      return 'default';
    default:
      return 'default';
  }
}

export function getRoleDescription(role: string): string {
  switch (role) {
    case 'admin':
      return 'Full system control';
    case 'editor':
      return 'Can build and modify workflows';
    case 'operator':
      return 'Can execute workflows and monitor';
    default:
      return 'Standard access';
  }
}

export function filterTeamspaces(groups: Group[], searchTerm: string): Group[] {
  return groups.filter(group =>
    group.name.toLowerCase().includes(searchTerm.toLowerCase())
  );
}

export function countTotalMembers(groups: Group[]): number {
  return groups.reduce((sum, group) => sum + (group.user_count || 0), 0);
}

/** Addresses to add: the chips plus the typed address, minus existing members. */
export function computeMemberEmailsToAdd(
  selectedUserEmails: string[],
  memberEmailInput: string,
  groupUsers: GroupUser[],
): string[] {
  return Array.from(new Set([
    ...selectedUserEmails, ...(memberEmailInput.trim() ? [memberEmailInput.trim()] : []),
  ])).filter(email => !groupUsers.some(user => user.email === email));
}

export function hasInvalidMemberEmail(emails: string[]): boolean {
  return emails.some(email => !/^[^\s@]+@[^\s@]+$/.test(email));
}

export function duplicateNameFor(source: Group): string {
  return `${source.name.slice(0, 75)} copy`;
}

/** Summary toast for a bulk member assignment. */
export function assignResultNotification(
  successCount: number,
  errorCount: number,
): { message: string; severity: NotificationSeverity } {
  const plural = successCount > 1 ? 's' : '';
  if (errorCount === 0) {
    return { message: `${successCount} member${plural} added successfully`, severity: 'success' };
  }
  if (successCount === 0) {
    return { message: 'Failed to add any members', severity: 'error' };
  }
  return { message: `${successCount} member${plural} added, ${errorCount} failed`, severity: 'warning' };
}
