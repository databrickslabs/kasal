import { useCallback, useEffect, useRef, useState, type ChangeEvent, type Dispatch, type DragEvent, type SetStateAction } from 'react';
import { AssetService } from '../../../../../api/chat/AssetService';
import { forgetKnowledgeFile, uploadKnowledgeFile } from '../../../api/knowledge';
import { isImageFile, measureImage } from '../../../utils/imageFiles';
import {
  newAttachmentId,
  readStoredAttachments,
  readyAttachmentGroups,
  writeStoredAttachments,
} from './attachments';
import type { Attachment } from './types';

/**
 * Restore pending (uploaded, unsent) attachments for the active session so an
 * uploaded file survives a page refresh / session switch, and keep the stored
 * copy in step with the chips.
 */
function useAttachmentPersistence(
  sessionId: string | null | undefined,
  attachments: Attachment[],
  setAttachments: Dispatch<SetStateAction<Attachment[]>>,
): void {
  useEffect(() => {
    if (sessionId) setAttachments(readStoredAttachments(sessionId));
  }, [sessionId, setAttachments]);
  useEffect(() => {
    if (sessionId) writeStoredAttachments(sessionId, attachments);
  }, [attachments, sessionId]);
}

/** Store one picked file: an image whole (assets), a document in the knowledge index. */
async function uploadFile(file: File, scope: string): Promise<Partial<Attachment>> {
  if (isImageFile(file)) {
    // An image is SHOWN, not searched: stored whole, referenced by id.
    const { width, height } = await measureImage(file);
    const asset = await AssetService.upload(file, { sessionId: scope, width, height });
    return { status: 'ready', assetId: asset.id, width: asset.width || width, height: asset.height || height };
  }
  const result = await uploadKnowledgeFile(file, scope);
  return { status: 'ready', path: result.path };
}

/**
 * Delete what a removed chip stored. Dropping only the chip left the file
 * searchable until the TTL expired it, which is not what "remove" means to the
 * person who clicked it. Fire-and-forget: the chip goes either way, and a
 * failed cleanup is still caught by the retention sweep.
 */
function forgetStored(attachment: Attachment | undefined, scope: string): void {
  if (attachment?.status !== 'ready') return;
  if (attachment.kind === 'image') {
    if (attachment.assetId) void AssetService.delete(attachment.assetId).catch(() => {});
  } else {
    void forgetKnowledgeFile(scope, attachment.name);
  }
}

/** The composer's attachment chips: uploads, removal and per-session persistence. */
export function useAttachments(sessionId: string | null | undefined) {
  const [attachments, setAttachments] = useState<Attachment[]>([]);
  useAttachmentPersistence(sessionId, attachments, setAttachments);
  // Stable per-mount id that scopes uploaded files in the Volume; group_id (from
  // the shared api client) is what scopes knowledge search, so any stable id works.
  const uploadScopeId = useRef(`chat-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`);
  const scope = sessionId || uploadScopeId.current;

  const patch = (id: string, change: Partial<Attachment>) =>
    setAttachments((prev) => prev.map((a) => (a.id === id ? { ...a, ...change } : a)));

  const addFiles = (files: File[]) => {
    files.forEach((file) => {
      const id = newAttachmentId(file);
      setAttachments((prev) => [
        ...prev,
        { id, name: file.name, size: file.size, status: 'uploading', kind: isImageFile(file) ? 'image' : 'file' },
      ]);
      uploadFile(file, scope).then(
        (change) => patch(id, change),
        (err) => patch(id, { status: 'error', error: err instanceof Error ? err.message : 'Upload failed' }),
      );
    });
  };

  const remove = (id: string) => {
    forgetStored(attachments.find((a) => a.id === id), scope);
    setAttachments((prev) => prev.filter((a) => a.id !== id));
  };

  // An image belongs to the message it was attached to; a document stays for follow-ups.
  const dropImages = () => setAttachments((prev) => prev.filter((a) => a.kind !== 'image'));

  const onFilesSelected = (e: ChangeEvent<HTMLInputElement>) => {
    if (e.target.files && e.target.files.length > 0) addFiles(Array.from(e.target.files));
    // Reset so selecting the same file again re-triggers change.
    e.target.value = '';
  };

  const { documents, images } = readyAttachmentGroups(attachments);
  // Block sending while any file is still uploading (don't drop in-flight files).
  const isUploading = attachments.some((a) => a.status === 'uploading');
  return { items: attachments, addFiles, onFilesSelected, remove, dropImages, documents, images, isUploading };
}

/** The composer as a drop target for files, with the "drop to attach" overlay state. */
export function useFileDrop(addFiles: (files: File[]) => void) {
  const [isDragging, setIsDragging] = useState(false);
  const dragDepth = useRef(0);

  const onDrop = (e: DragEvent) => {
    e.preventDefault();
    dragDepth.current = 0;
    setIsDragging(false);
    if (e.dataTransfer.files && e.dataTransfer.files.length > 0) {
      addFiles(Array.from(e.dataTransfer.files));
    }
  };
  const onDragEnter = (e: DragEvent) => {
    if (Array.from(e.dataTransfer.types).includes('Files')) {
      dragDepth.current += 1;
      setIsDragging(true);
    }
  };
  const onDragLeave = useCallback(() => {
    dragDepth.current = Math.max(0, dragDepth.current - 1);
    if (dragDepth.current === 0) setIsDragging(false);
  }, []);
  const onDragOver = useCallback((e: DragEvent) => e.preventDefault(), []);
  return { isDragging, handlers: { onDrop, onDragOver, onDragEnter, onDragLeave } };
}
