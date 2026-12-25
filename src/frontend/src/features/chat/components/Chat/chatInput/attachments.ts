import type { Attachment } from './types';

/**
 * Pending composer attachments: how they persist per session, and how a chip
 * describes one.
 */

// There is no theme token for an error state in the chat chrome; this is the
// red the chat uses for errors elsewhere.
export const ATTACHMENT_ERROR_COLOR = '#ef4444';

export const attachmentsKey = (sessionId: string): string => `kasal-chat-attachments-${sessionId}`;

/** The session's stored attachments; corrupt or non-array data reads as none. */
export function readStoredAttachments(sessionId: string): Attachment[] {
  try {
    const raw = localStorage.getItem(attachmentsKey(sessionId));
    const stored = raw ? (JSON.parse(raw) as Attachment[]) : [];
    return Array.isArray(stored) ? stored : [];
  } catch {
    return [];
  }
}

/**
 * Persist only the ready (fully uploaded) attachments; transient
 * uploading/error chips are not restored.
 */
export function writeStoredAttachments(sessionId: string, attachments: Attachment[]): void {
  const ready = attachments.filter((a) => a.status === 'ready');
  try {
    if (ready.length > 0) {
      localStorage.setItem(attachmentsKey(sessionId), JSON.stringify(ready));
    } else {
      localStorage.removeItem(attachmentsKey(sessionId));
    }
  } catch {
    /* ignore storage failures */
  }
}

export function newAttachmentId(file: File): string {
  return `${file.name}-${file.size}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
}

export function formatBytes(bytes: number): string {
  if (!bytes) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB'];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, i);
  return `${val >= 10 || i === 0 ? Math.round(val) : val.toFixed(1)} ${units[i]}`;
}

/** The small trailing label on a chip: the size once uploaded. */
export function attachmentSizeLabel(a: Attachment): string {
  const labels: Record<Attachment['status'], () => string> = {
    ready: () => formatBytes(a.size),
    error: () => 'failed',
    uploading: () => '…',
  };
  return labels[a.status]();
}

export type AttachmentIconKind = 'thumb' | 'uploading' | 'error' | 'file';

/** What leads a chip: a stored image's thumbnail, else the upload state's icon. */
export function attachmentIconKind(a: Attachment): AttachmentIconKind {
  if (a.kind === 'image' && a.status === 'ready' && a.assetId) return 'thumb';
  if (a.status === 'uploading' || a.status === 'error') return a.status;
  return 'file';
}

/** Ready attachments, split into knowledge documents and stored images. */
export function readyAttachmentGroups(attachments: Attachment[]): { documents: Attachment[]; images: Attachment[] } {
  const ready = attachments.filter((a) => a.status === 'ready');
  return {
    documents: ready.filter((a) => a.kind !== 'image'),
    images: ready.filter((a) => a.kind === 'image' && a.assetId),
  };
}
