import { describe, it, expect, vi, afterEach } from 'vitest';
import {
  attachmentIconKind,
  attachmentSizeLabel,
  attachmentsKey,
  formatBytes,
  readStoredAttachments,
  readyAttachmentGroups,
  writeStoredAttachments,
} from './attachments';
import type { Attachment } from './types';

const att = (over: Partial<Attachment>): Attachment => ({ id: 'x', name: 'x', size: 2048, status: 'ready', ...over });

afterEach(() => {
  vi.restoreAllMocks();
  localStorage.clear();
});

describe('attachment storage', () => {
  it('stores only ready attachments, and removes the key when none are', () => {
    writeStoredAttachments('s1', [att({ id: 'a' }), att({ id: 'b', status: 'uploading' })]);
    expect(readStoredAttachments('s1').map((a) => a.id)).toEqual(['a']);
    writeStoredAttachments('s1', [att({ status: 'error' })]);
    expect(localStorage.getItem(attachmentsKey('s1'))).toBeNull();
  });

  it('reads corrupt or non-array data as none, and a missing key as none', () => {
    expect(readStoredAttachments('missing')).toEqual([]);
    localStorage.setItem(attachmentsKey('bad'), '{not json');
    expect(readStoredAttachments('bad')).toEqual([]);
    localStorage.setItem(attachmentsKey('obj'), '{"a":1}');
    expect(readStoredAttachments('obj')).toEqual([]);
  });

  it('ignores storage failures', () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('quota'); });
    expect(() => writeStoredAttachments('s1', [att({})])).not.toThrow();
  });
});

describe('chip labels', () => {
  it('formats sizes', () => {
    expect(formatBytes(0)).toBe('0 B');
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(1536)).toBe('1.5 KB');
    expect(formatBytes(20 * 1024)).toBe('20 KB');
    expect(formatBytes(1024 ** 4)).toBe('1024 GB');
  });

  it('shows the size once ready, "failed" on error and an ellipsis while uploading', () => {
    expect(attachmentSizeLabel(att({}))).toBe('2.0 KB');
    expect(attachmentSizeLabel(att({ status: 'error' }))).toBe('failed');
    expect(attachmentSizeLabel(att({ status: 'uploading' }))).toBe('…');
  });

  it('leads a stored image with its thumbnail, anything else with its state icon', () => {
    expect(attachmentIconKind(att({ kind: 'image', assetId: 'a1' }))).toBe('thumb');
    expect(attachmentIconKind(att({ kind: 'image' }))).toBe('file');
    expect(attachmentIconKind(att({ kind: 'image', status: 'uploading' }))).toBe('uploading');
    expect(attachmentIconKind(att({ status: 'error' }))).toBe('error');
    expect(attachmentIconKind(att({ kind: 'file' }))).toBe('file');
  });
});

describe('readyAttachmentGroups', () => {
  it('splits ready attachments into documents and stored images', () => {
    const groups = readyAttachmentGroups([
      att({ id: 'doc' }),
      att({ id: 'img', kind: 'image', assetId: 'a1' }),
      att({ id: 'img-no-asset', kind: 'image' }),
      att({ id: 'pending', status: 'uploading' }),
    ]);
    expect(groups.documents.map((a) => a.id)).toEqual(['doc']);
    expect(groups.images.map((a) => a.id)).toEqual(['img']);
  });
});
