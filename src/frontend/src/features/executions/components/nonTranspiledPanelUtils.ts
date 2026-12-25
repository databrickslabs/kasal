

/** Stable per-item key for the review annotation map. */
export const untranslatableKey = (item: { table_key: string; original_name: string }): string =>
  `${item.table_key}::${item.original_name}`;

/** Human labels for the review status dropdown. */
export const REVIEW_STATUS_OPTIONS: Array<{ value: ReviewStatus; label: string }> = [
  { value: 'todo', label: 'To translate' },
  { value: 'hand_written', label: 'Hand-written' },
  { value: 'wont_fix', label: 'Not needed' },
  { value: 'needs_info', label: 'Needs info' },
];

/** Triage status a reviewer can assign to a non-transpiled item. */
export type ReviewStatus = 'todo' | 'wont_fix' | 'hand_written' | 'needs_info';
