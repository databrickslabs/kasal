/** One line of a run's trace as the chat shows it; a leaf module so that the
 *  components that show or hold trace lines do not import the chat message
 *  component (which imports them back). */
export interface TraceEntryData {
  label: string;
  sublabel?: string;
  durationMs?: number;
  source?: string;
  kind: 'tool_call' | 'tool_result' | 'event';
  detail?: string;
  timestamp: number;
}
