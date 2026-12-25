// Layout constants shared by the timeline outline and its rows, so both agree
// on indentation and on the duration column.

// Below this threshold the duration column renders blank — the time still
// belongs to that row conceptually (sub-50ms rounding noise is acceptable
// slack in the task-span accounting).
export const MIN_ROW_DURATION_MS = 50;

// One level of timeline depth (MUI spacing units). The run reads as the
// execution DAG: FLOW STARTED (0) > CREW STARTED (one level in) > agent card
// (two levels in). Depth is applied relative to what is actually above a row,
// so a crew-only run starts at 0 instead of being indented under nothing.
export const CREW_ROW_INDENT = 2;

// Shared duration column: ONE right-aligned muted slot on every event row.
// The value is the row's ADDITIVE wall-time slice (own timestamp → next
// visible row; last row → task end) so row durations sum to the task span.
// Intrinsic op times are detail in the row's output dialog, not column values.
export const DURATION_COLUMN_SX = {
  minWidth: 56,
  textAlign: 'right',
  fontFamily: 'monospace',
  fontVariantNumeric: 'tabular-nums',
  color: 'text.secondary',
  flexShrink: 0,
} as const;

// Single hover affordance for clickable rows: a muted chevron that fades in.
export const OPEN_ICON_SX = {
  fontSize: 16,
  color: 'text.secondary',
  opacity: 0,
  transition: 'opacity 0.15s',
  flexShrink: 0,
} as const;
