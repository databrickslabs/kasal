import type { ResultValue } from '../../../../types/execution/result';

/** A run result as the dialog renders it: an object of named values, or a bare string. */
export type ResultDisplayValue = Record<string, ResultValue> | string;

export function formatValue(value: unknown): string {
  if (typeof value === 'object' && value !== null) {
    return JSON.stringify(value, null, 2);
  }
  return String(value ?? '');
}

export function isMarkdown(text: string): boolean {
  // Simple check for common markdown patterns
  const markdownPatterns = [
    /^#+ /m,           // Headers
    /\*\*.+\*\*/,      // Bold
    /_.+_/,            // Italic
    /\[.+\]\(.+\)/,    // Links
    /^\s*[-*+]\s/m,    // Lists
    /^\s*\d+\.\s/m,    // Numbered lists
    /```[\s\S]*```/,   // Code blocks
    /^\s*>/m,          // Blockquotes
  ];
  return markdownPatterns.some(pattern => pattern.test(text));
}

export function isHTML(text: string): boolean {
  // First check if it's HTML wrapped in markdown code block
  if (text.match(/^```(html|HTML)\s*\n[\s\S]*\n```\s*$/)) {
    return true;
  }

  // Check if the text contains HTML tags
  const htmlPatterns = [
    /<\/?[a-z][\s\S]*>/i,  // HTML tags
    /<!DOCTYPE\s+html/i,    // DOCTYPE declaration
    /<html[^>]*>/i,          // HTML tag
    /<body[^>]*>/i,          // Body tag
    /<div[^>]*>/i,           // Div tag
    /<p[^>]*>/i,             // Paragraph tag
    /<h[1-6][^>]*>/i,        // Header tags
    /<table[^>]*>/i,         // Table tag
  ];
  return htmlPatterns.some(pattern => pattern.test(text));
}

/** True when any top-level value of the result is an HTML string (drives the HTML view). */
export function hasHtmlValue(result: unknown): boolean {
  if (!result || typeof result !== 'object') return false;
  return Object.values(result).some(value => typeof value === 'string' && isHTML(value));
}

// Create a stable key for the iframe based on the HTML content
export function getHtmlKey(html: string): string {
  // Create a simple hash of the first 100 chars to identify unique content
  const sample = html.substring(0, 100);
  let hash = 0;
  for (let i = 0; i < sample.length; i++) {
    const char = sample.charCodeAt(i);
    hash = ((hash << 5) - hash) + char;
    hash = hash & hash; // Convert to 32bit integer
  }
  return hash.toString();
}

/** Parses a JSON object or array held in a string; undefined when it is not one. */
function parseEmbeddedJson(text: string): ResultDisplayValue | undefined {
  const trimmed = text.trim();
  if (!trimmed.startsWith('{') && !trimmed.startsWith('[')) return undefined;
  try {
    return JSON.parse(trimmed);
  } catch {
    return undefined;
  }
}

/**
 * Unwraps a result that was stored as a JSON string, or as a single-key object
 * whose only value is a JSON string. Anything else is returned unchanged.
 */
export function unwrapResult(result: ResultDisplayValue): ResultDisplayValue {
  if (!result) return {};
  if (typeof result === 'string') {
    return parseEmbeddedJson(result) ?? result;
  }
  const keys = Object.keys(result);
  if (keys.length === 1) {
    const val = result[keys[0]];
    if (typeof val === 'string') {
      return parseEmbeddedJson(val) ?? result;
    }
  }
  return result;
}

/** The plain-text form copied to the clipboard. */
export function buildCopyText(value: ResultDisplayValue): string {
  if (typeof value === 'string') return value;
  if (typeof value !== 'object' || value === null) return String(value);
  const entries = Object.entries(value);
  if (entries.length === 1 && entries[0][0].toLowerCase() === 'value') {
    // If there's only a 'Value' key, copy just its content
    return String(entries[0][1]);
  }
  // Format as key-value pairs
  return entries.map(([key, entry]) => {
    if (typeof entry === 'string') {
      return `${key}:\n${entry}`;
    }
    return `${key}:\n${JSON.stringify(entry, null, 2)}`;
  }).join('\n\n');
}
