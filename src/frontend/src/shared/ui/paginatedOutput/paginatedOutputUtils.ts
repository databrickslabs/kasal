/**
 * Pure helpers behind PaginatedOutput: formatting, page splitting and the
 * size thresholds that decide when large content gets a warning.
 */
import { isPlanningOutput } from '../planningOutputFormatterUtils';

export type OutputContent = string | Record<string, unknown> | undefined;

// Size thresholds in characters
export const SIZE_THRESHOLDS = {
  SMALL: 10000,      // 10KB - no pagination needed
  MEDIUM: 100000,    // 100KB - paginate with standard controls
  LARGE: 500000,     // 500KB - paginate with warning
  HUGE: 1000000,     // 1MB - strong warning about performance
};

export const DEFAULT_PAGE_SIZE = 10000; // 10,000 characters per page

// Event types where planning formatting should NOT be applied
export const EXCLUDED_EVENT_TYPES_FOR_PLANNING = [
  'llm_request',
  'llm_response',
  'llm_call',
  'llm_guardrail',
  'agent_reasoning',
  'agent_reasoning_error',
];

/** How large the content is, relative to the warning thresholds. */
export type SizeLevel = 'huge' | 'large' | 'normal';

export const sizeLevelOf = (contentSize: number): SizeLevel => {
  if (contentSize > SIZE_THRESHOLDS.HUGE) return 'huge';
  if (contentSize > SIZE_THRESHOLDS.LARGE) return 'large';
  return 'normal';
};

/** Pull the JSON payload out of a `ToolResult(result="...")` string, if it parses. */
const formatToolResult = (content: string): string => {
  const match = content.match(/result="([^"]+)"/);
  if (!match) return content;
  try {
    const parsed = JSON.parse(match[1].replace(/'/g, '"'));
    return JSON.stringify(parsed, null, 2);
  } catch {
    return content;
  }
};

/**
 * Formats content for display, handling both string and object types
 */
export const formatContent = (content: OutputContent): string => {
  if (!content) return 'No output available';

  if (typeof content === 'string') {
    // Clean up tool results and other formatted strings
    return content.includes('ToolResult') ? formatToolResult(content) : content;
  }

  return JSON.stringify(content, null, 2);
};

/** Where the page starting at `startIndex` ends, preferring a newline near the end. */
const pageEndIndex = (content: string, startIndex: number, pageSize: number): number => {
  const endIndex = startIndex + pageSize;
  if (endIndex >= content.length) return content.length;

  // Try to break at a newline if possible (within 50% of page size from end)
  const searchStart = startIndex + Math.floor(pageSize * 0.5);
  const lastNewline = content.lastIndexOf('\n', endIndex);
  return lastNewline > searchStart ? lastNewline + 1 : endIndex;
};

/**
 * Splits content into pages, trying to break at natural boundaries (newlines)
 */
export const splitContentIntoPages = (content: string, pageSize: number): string[] => {
  if (content.length <= pageSize) return [content];

  const pages: string[] = [];
  let startIndex = 0;

  while (startIndex < content.length) {
    const endIndex = pageEndIndex(content, startIndex, pageSize);
    pages.push(content.slice(startIndex, endIndex));
    startIndex = endIndex;
  }

  return pages;
};

/**
 * Formats byte size for display
 */
export const formatSize = (bytes: number): string => {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
};

/** Planning formatting applies only to planning-shaped content outside the excluded event types. */
export const isPlanningEventContent = (
  formattedContent: string,
  eventType: string | undefined,
): boolean => {
  // Don't apply planning formatting to excluded event types
  if (eventType && EXCLUDED_EVENT_TYPES_FOR_PLANNING.includes(eventType)) {
    return false;
  }
  return isPlanningOutput(formattedContent);
};
