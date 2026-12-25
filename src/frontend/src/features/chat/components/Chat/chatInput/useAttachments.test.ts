import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { AssetService } from '../../../../../api/chat/AssetService';
import { forgetKnowledgeFile } from '../../../api/knowledge';
import { attachmentsKey } from './attachments';
import { useAttachments } from './useAttachments';

vi.mock('../../../api/knowledge', () => ({
  uploadKnowledgeFile: vi.fn(),
  forgetKnowledgeFile: vi.fn().mockResolvedValue(true),
}));

const stored = [
  { id: 'img', name: 'cat.png', size: 1, status: 'ready', kind: 'image', assetId: 'asset-1' },
  { id: 'img-no-asset', name: 'dog.png', size: 1, status: 'ready', kind: 'image' },
  { id: 'doc', name: 'a.pdf', size: 1, status: 'ready', kind: 'file' },
];

beforeEach(() => {
  vi.clearAllMocks();
  localStorage.clear();
  localStorage.setItem(attachmentsKey('s1'), JSON.stringify(stored));
});

describe('useAttachments — removing a stored attachment', () => {
  it('deletes a stored image asset, and skips an image that never got one', () => {
    const del = vi.spyOn(AssetService, 'delete').mockResolvedValue(undefined);
    const { result } = renderHook(() => useAttachments('s1'));
    act(() => result.current.remove('img'));
    expect(del).toHaveBeenCalledWith('asset-1');
    act(() => result.current.remove('img-no-asset'));
    expect(del).toHaveBeenCalledTimes(1);
    expect(forgetKnowledgeFile).not.toHaveBeenCalled();
    expect(result.current.items.map((a) => a.id)).toEqual(['doc']);
  });

  it('forgets a document from the knowledge index, scoped to the session', () => {
    const { result } = renderHook(() => useAttachments('s1'));
    act(() => result.current.remove('doc'));
    expect(forgetKnowledgeFile).toHaveBeenCalledWith('s1', 'a.pdf');
  });

  it('removing a chip that is not ready, or not there, deletes nothing', () => {
    const del = vi.spyOn(AssetService, 'delete');
    const { result } = renderHook(() => useAttachments('s1'));
    act(() => result.current.remove('unknown'));
    expect(del).not.toHaveBeenCalled();
    expect(forgetKnowledgeFile).not.toHaveBeenCalled();
    expect(result.current.items).toHaveLength(3);
  });

  it('a failed asset delete is swallowed', async () => {
    vi.spyOn(AssetService, 'delete').mockRejectedValue(new Error('gone'));
    const { result } = renderHook(() => useAttachments('s1'));
    await act(async () => result.current.remove('img'));
    expect(result.current.items).toHaveLength(2);
  });
});
