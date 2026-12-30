import { act, renderHook } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { apiClient } from '../../../../shared/api/client';
import { usePermissionStore } from '../../../../store/permissions';
import { useGroupStore } from '../../../../store/groups';
import { useDeleteRecords } from './useDeleteRecords';

vi.mock('../../../../shared/api/client', () => ({ apiClient: { delete: vi.fn(), get: vi.fn() } }));

const signIn = (userRole: 'admin' | 'editor' | 'operator', isSystemAdmin = false) => {
  usePermissionStore.setState({ userRole, isSystemAdmin });
  useGroupStore.setState({ currentGroupId: 'team' });
};
const hook = () => renderHook(() => useDeleteRecords({ fetchRecords: vi.fn(), resetFilters: vi.fn() })).result;

describe('useDeleteRecords', () => {
  beforeEach(() => vi.clearAllMocks());

  it('is offered only to those the server lets clear the workspace', () => {
    signIn('editor');
    expect(hook().current.canDelete).toBe(false);
    signIn('admin');
    expect(hook().current.canDelete).toBe(true);
    signIn('operator', true);
    expect(hook().current.canDelete).toBe(true);
  });

  it('shows why the server refused', async () => {
    signIn('admin');
    vi.mocked(apiClient.delete).mockRejectedValue(
      Object.assign(new Error('Request failed with status code 403'), { response: { status: 403, data: { detail: 'Only admins can' } } }),
    );
    const result = hook();
    await act(() => result.current.deleteAll());
    expect(result.current.feedback).toEqual({ severity: 'error', message: 'Delete failed: Only admins can' });
  });
});
