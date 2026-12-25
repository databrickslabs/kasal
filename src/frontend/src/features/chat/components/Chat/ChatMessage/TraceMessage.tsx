import React, { useState } from 'react';
import type { TraceEntryData } from '../../../types/traceEntry';
import { TraceDetail, findInlineTraceRenderer } from '../traces/index';
import { formatDurationMs } from './durationLabel';

/**
 * Trace entry. Some tools render their RESULT directly in the chat instead of
 * behind the collapsed pill (e.g. Genie shows its answer Perplexity-style, with
 * the question + SQL tucked into a collapsible). When a tool_result has such an
 * inline renderer, use it.
 */
export const TraceMessage: React.FC<{ data: TraceEntryData }> = ({ data }) => {
  const [open, setOpen] = useState(false);
  const hasDetail = Boolean(data.detail && data.detail.trim().length > 0);

  const Inline =
    data.kind === 'tool_result' && hasDetail
      ? findInlineTraceRenderer(data.detail as string, data.label)
      : undefined;
  if (Inline) {
    return (
      <div className="px-4 my-1">
        <Inline
          detail={data.detail as string}
          label={data.label}
          sublabel={data.sublabel}
          durationMs={data.durationMs}
        />
      </div>
    );
  }

  return (
    <TracePill
      data={data}
      hasDetail={hasDetail}
      open={open}
      onToggle={() => setOpen((v) => !v)}
    />
  );
};

interface TracePillProps {
  data: TraceEntryData;
  hasDetail: boolean;
  open: boolean;
  onToggle: () => void;
}

const TracePill: React.FC<TracePillProps> = ({ data, hasDetail, open, onToggle }) => {
  const isPending = data.kind === 'tool_call' && data.durationMs === undefined;
  const durationLabel = formatDurationMs(data.durationMs);

  return (
    <div className="px-4 my-1">
      <button
        type="button"
        onClick={() => hasDetail && onToggle()}
        className="flex items-center gap-2 text-left rounded-lg px-3 py-1.5 w-full max-w-[85%] transition-colors hover:opacity-90"
        disabled={!hasDetail}
        style={{
          backgroundColor: 'var(--bg-secondary)',
          border: '1px solid var(--border-color)',
          cursor: hasDetail ? 'pointer' : 'default',
        }}
      >
        <TraceStatusIcon data={data} isPending={isPending} />
        <span className="text-xs font-medium" style={{ color: 'var(--text-primary)' }}>
          {data.label}
        </span>
        {data.sublabel && (
          <span className="text-xs font-mono truncate max-w-[280px]" style={{ color: 'var(--text-muted)' }}>
            {data.sublabel}
          </span>
        )}
        <div className="flex items-center gap-2 ml-auto flex-shrink-0">
          {durationLabel && (
            <span className="text-[10px] font-mono" style={{ color: 'var(--text-muted)' }}>
              · {durationLabel}
            </span>
          )}
          {hasDetail && (
            <svg
              className="w-3 h-3 flex-shrink-0 transition-transform"
              style={{
                color: 'var(--text-muted)',
                transform: open ? 'rotate(90deg)' : 'rotate(0deg)',
              }}
              fill="none"
              viewBox="0 0 24 24"
              stroke="currentColor"
              strokeWidth={2}
            >
              <path strokeLinecap="round" strokeLinejoin="round" d="M8.25 4.5l7.5 7.5-7.5 7.5" />
            </svg>
          )}
        </div>
      </button>
      {open && data.detail && <TraceDetail detail={data.detail} label={data.label} indentClass="ml-3" />}
    </div>
  );
};

/** Spinner while a tool call is pending; otherwise a check (tool) or dot (event). */
const TraceStatusIcon: React.FC<{ data: TraceEntryData; isPending: boolean }> = ({ data, isPending }) => {
  if (isPending) {
    return (
      <div
        className="w-3 h-3 rounded-full border-2 border-t-transparent animate-spin flex-shrink-0"
        style={{ borderColor: 'var(--border-color)', borderTopColor: 'var(--accent)' }}
      />
    );
  }
  return (
    <svg
      className="w-3.5 h-3.5 flex-shrink-0"
      style={{ color: data.kind === 'event' ? 'var(--text-muted)' : 'var(--accent)' }}
      fill="none"
      viewBox="0 0 24 24"
      stroke="currentColor"
      strokeWidth={2}
    >
      {data.kind === 'event' ? (
        <circle cx="12" cy="12" r="3" />
      ) : (
        <path strokeLinecap="round" strokeLinejoin="round" d="M4.5 12.75l6 6 9-13.5" />
      )}
    </svg>
  );
};
