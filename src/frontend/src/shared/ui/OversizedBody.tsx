import React, { useState } from 'react';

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

const formatSize = (chars: number): string =>
  chars >= 1_000_000
    ? `${(chars / 1_000_000).toFixed(1)} MB`
    : `${Math.round(chars / 1000)} KB`;

interface OversizedBodyProps {
  /** Size in characters (see bodyChars). */
  size: number;
  /** What is hidden, for the placeholder text, e.g. "This result". */
  label: string;
  children: React.ReactNode;
}

/** Renders children as-is up to LARGE_BODY_BYTES; above it, a size placeholder with "Show". */
const OversizedBody: React.FC<OversizedBodyProps> = ({ size, label, children }) => {
  const [expanded, setExpanded] = useState(false);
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
