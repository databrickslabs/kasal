import React from 'react';
import { isImageFile } from '../../../utils/imageFiles';
import { growTextarea } from './composerConfig';
import { UploadCloudIcon } from './composerIcons';
import type { useFileDrop } from './useAttachments';

type DropTarget = ReturnType<typeof useFileDrop>;

const DropOverlay: React.FC = () => (
  <div
    className="absolute inset-0 z-20 flex items-center justify-center rounded-3xl pointer-events-none animate-fade-in"
    style={{ backgroundColor: 'color-mix(in srgb, var(--bg-input) 86%, transparent)' }}
  >
    <div className="flex items-center gap-2 text-sm font-medium" style={{ color: 'var(--accent)' }}>
      <UploadCloudIcon />
      Drop files to attach as knowledge
    </div>
  </div>
);

/**
 * The composer's input container — a rounded two-row layout, and a drop target
 * for files. No `overflow-hidden`: the MCP picker's popover is an absolutely-
 * positioned menu that must escape the container's bounds (same decision as
 * the run-activity container's Genie dropdown). The rounded border + bg
 * already round the corners without clipping.
 */
export const ComposerShell: React.FC<{ drop: DropTarget; children: React.ReactNode }> = ({ drop, children }) => (
  <div
    className="kasal-input-shell rounded-3xl relative transition-all"
    style={{
      backgroundColor: 'var(--bg-input)',
      border: `1px solid ${drop.isDragging ? 'var(--accent)' : 'var(--border-color)'}`,
      boxShadow: drop.isDragging
        ? '0 0 0 3px color-mix(in srgb, var(--accent) 22%, transparent)'
        : 'var(--shadow-input)',
    }}
    {...drop.handlers}
  >
    {drop.isDragging && <DropOverlay />}
    {children}
  </div>
);

interface ComposerTextareaProps {
  inputRef: React.RefObject<HTMLTextAreaElement>;
  value: string;
  placeholder: string;
  disabled: boolean;
  onChange: (value: string) => void;
  onKeyDown: (e: React.KeyboardEvent) => void;
  onFocus: () => void;
  onBlur: () => void;
  /** Images pasted into the textarea (a pasted screenshot is the main way one arrives). */
  onPasteImages: (files: File[]) => void;
}

/** The composer's top row: the auto-growing textarea. */
export const ComposerTextarea: React.FC<ComposerTextareaProps> = ({
  inputRef, value, placeholder, disabled, onChange, onKeyDown, onFocus, onBlur, onPasteImages,
}) => {
  const onPaste = (e: React.ClipboardEvent) => {
    if (disabled) return;
    const files = Array.from(e.clipboardData?.files || []).filter(isImageFile);
    if (files.length > 0) {
      e.preventDefault();
      onPasteImages(files);
    }
  };
  return (
    <div className="flex items-start px-5 pt-4 pb-1">
      <textarea
        ref={inputRef}
        value={value}
        onPaste={onPaste}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={onKeyDown}
        onFocus={onFocus}
        onBlur={onBlur}
        placeholder={placeholder}
        readOnly={disabled}
        rows={2}
        className="w-full resize-none bg-transparent text-[15px] outline-none read-only:opacity-50 max-h-40 overflow-y-auto leading-relaxed"
        style={{
          color: 'var(--text-primary)',
          minHeight: '52px',
        }}
        onInput={(e) => growTextarea(e.target as HTMLTextAreaElement)}
      />
    </div>
  );
};
