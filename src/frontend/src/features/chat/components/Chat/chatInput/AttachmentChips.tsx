import React from 'react';
import AssetThumb from '../AssetThumb';
import {
  ATTACHMENT_ERROR_COLOR,
  attachmentIconKind,
  attachmentSizeLabel,
  type AttachmentIconKind,
} from './attachments';
import { CloseIcon, ErrorIcon, FileIcon, Spinner } from './composerIcons';
import type { Attachment } from './types';

const CHIP_ICONS: Record<AttachmentIconKind, (a: Attachment) => React.ReactNode> = {
  thumb: (a) => <AssetThumb id={a.assetId as string} name={a.name} size={22} />,
  uploading: () => <Spinner className="w-3.5 h-3.5 animate-spin flex-shrink-0" style={{ color: 'var(--text-muted)' }} />,
  error: () => <ErrorIcon color={ATTACHMENT_ERROR_COLOR} />,
  file: () => <FileIcon />,
};

const AttachmentChip: React.FC<{ attachment: Attachment; onRemove: (id: string) => void }> = ({ attachment: a, onRemove }) => {
  const failed = a.status === 'error';
  return (
    <div
      className="group/chip flex items-center gap-1.5 max-w-[230px] rounded-lg pl-2 pr-1 py-1 animate-slide-up"
      style={{
        backgroundColor: 'var(--bg-secondary)',
        border: `1px solid ${failed ? ATTACHMENT_ERROR_COLOR : 'var(--border-color)'}`,
      }}
      title={failed ? a.error : a.name}
    >
      {CHIP_ICONS[attachmentIconKind(a)](a)}
      <span className="truncate text-xs font-medium" style={{ color: failed ? ATTACHMENT_ERROR_COLOR : 'var(--text-primary)' }}>
        {a.name}
      </span>
      <span className="text-[10px] flex-shrink-0" style={{ color: 'var(--text-muted)' }}>
        {attachmentSizeLabel(a)}
      </span>
      <button
        onClick={() => onRemove(a.id)}
        className="flex-shrink-0 w-5 h-5 rounded-md flex items-center justify-center transition-colors hover:opacity-100 opacity-60"
        style={{ color: 'var(--text-muted)' }}
        title="Remove"
        aria-label={`Remove ${a.name}`}
      >
        <CloseIcon />
      </button>
    </div>
  );
};

/** The composer's pending attachments, one removable chip each; nothing when there are none. */
const AttachmentChips: React.FC<{ attachments: Attachment[]; onRemove: (id: string) => void }> = ({ attachments, onRemove }) => {
  if (attachments.length === 0) return null;
  return (
    <div className="flex flex-wrap gap-2 px-5 pb-1.5">
      {attachments.map((a) => (
        <AttachmentChip key={a.id} attachment={a} onRemove={onRemove} />
      ))}
    </div>
  );
};

export default AttachmentChips;
