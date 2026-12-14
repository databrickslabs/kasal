import React, { useState } from 'react';
import { formatSize } from './bodySize';

/**
 * Bodies above this size are not drawn on mount. A chat message, a run result
 * or an A2UI surface can run to megabytes; rendering that synchronously freezes
 * the page, so it waits behind an explicit "Show" action.
 */
export const LARGE_BODY_BYTES = 200_000;

/**
 * Approximate size of a value's body: string length, or the length of its JSON
 * text. Characters stand in for bytes; the difference is small for the
 * YAML/markdown/JSON these bodies hold.
 */
export function bodyChars(value: unknown): number {
  if (value == null) return 0;
  if (typeof value === 'string') return value.length;
  try {
    return JSON.stringify(value)?.length ?? 0;
  } catch {
    return 0;
  }
}


interface OversizedBodyProps {
  /** Size in characters (see bodyChars). */
  size: number;
  /** What is hidden, for the placeholder text, e.g. "This result". */
  label: string;
  children: React.ReactNode;
  /** Start open — for a body the reader has already asked to see. */
  defaultExpanded?: boolean;
}

/** Renders children as-is up to LARGE_BODY_BYTES; above it, a size placeholder with "Show". */
const OversizedBody: React.FC<OversizedBodyProps> = ({ size, label, children, defaultExpanded = false }) => {
  const [expanded, setExpanded] = useState(defaultExpanded);
  if (size <= LARGE_BODY_BYTES || expanded) return <>{children}</>;
  return (
    <div
      className="flex items-center gap-2 text-[13px] py-2"
      style={{ color: 'var(--text-muted)' }}
    >
      <span>
        {label} is {formatSize(size)} and is not drawn until you open it.
      </span>
      <button
        type="button"
        onClick={() => setExpanded(true)}
        className="underline cursor-pointer"
        style={{ color: 'var(--accent)' }}
      >
        Show
      </button>
    </div>
  );
};

export default OversizedBody;
