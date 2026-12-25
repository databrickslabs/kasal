/**
 * Reading the answer out of a builder chat message's content: the markdown
 * answer inside a result envelope, JSON to pretty-print, and the compact
 * markdown spacing results render with.
 */

type Fields = Record<string, unknown>;

const isPlainObject = (value: unknown): value is Fields =>
  Boolean(value) && typeof value === 'object' && !Array.isArray(value);

/** Pick the human-readable answer out of a result envelope object: the runner
 *  emits `{text, a2ui}`, older runs stored `{value: "<markdown>"}`. */
export const pickEnvelopeText = (obj: Fields): string | null => {
  for (const key of ['text', 'value']) {
    const v = obj[key];
    if (typeof v === 'string' && v.trim()) return v;
  }
  return null;
};

/** The JSON object a content string holds, or null (not `{…}`, invalid, an array). */
function parseObject(raw: string): Fields | null {
  const trimmed = raw.trim();
  if (!trimmed.startsWith('{')) return null;
  try {
    const parsed: unknown = JSON.parse(trimmed);
    return isPlainObject(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

/**
 * The answer inside one `result` / `output` wrapper, or null to keep looking.
 * A wrapped string that is not itself JSON IS the answer (even when blank,
 * which ends the search with no answer).
 */
function unwrapText(wrapped: unknown): string | null {
  if (typeof wrapped === 'string') {
    const nested = extractResultText(wrapped);
    if (nested) return nested;
    return wrapped.trim().startsWith('{') ? null : wrapped;
  }
  return isPlainObject(wrapped) ? pickEnvelopeText(wrapped) : null;
}

/**
 * Extract the markdown answer text from a result message's content, or null
 * when there is none (plain markdown, raw JSON without a text field, …).
 * Accepts the `{text, a2ui}` envelope, the legacy `{value}` shape, and the
 * same one-level `{result: {…}}` / `{output: "<json>"}` wrappers `toSurface`
 * unwraps — deliberately WITHOUT a deep walk, so a component's own `text`
 * prop inside the a2ui surface can never be mistaken for the answer.
 */
export function extractResultText(raw: string): string | null {
  const obj = parseObject(raw);
  if (!obj) return null;
  const direct = pickEnvelopeText(obj);
  if (direct) return direct;
  for (const key of ['result', 'output']) {
    const text = unwrapText(obj[key]);
    if (text !== null) return text;
  }
  return null;
}

/** Parse content as JSON; `{ value }` on success (the value may be null), else null. */
export function parseJson(text: string): { value: unknown } | null {
  try {
    return { value: JSON.parse(text) };
  } catch {
    return null;
  }
}

/** A trace's JSON payload, unwrapped from a ```json fence when it has one. */
export function parseTraceJson(content: string): { value: unknown } | null {
  const codeBlockMatch = content.match(/^```(?:json)?\s*\n([\s\S]*?)\n```$/);
  return parseJson(codeBlockMatch ? codeBlockMatch[1].trim() : content);
}

const LIST_ITEM = [/^[-*•]\s/, /^\d+\.\s/];
const isListItem = (line: string) => LIST_ITEM.some((re) => re.test(line));
const isHeader = (line: string) => /^#+\s/.test(line);

/** Whether a blank line follows `line` (headers, list ends, paragraph breaks). */
function needsBlankAfter(line: string, nextLine: string, isLast: boolean): boolean {
  const header = isHeader(line);
  if (header) return !isLast;
  const listItem = isListItem(line);
  const nextIsListItem = isListItem(nextLine);
  if (listItem) return !nextIsListItem && nextLine !== '';
  return nextLine !== '' && !nextIsListItem;
}

/** Normalize a result's markdown: trim lines, drop empty ones, and re-insert
 *  single blank lines around headers / after lists / between paragraphs so the
 *  rendered markdown stays compact without excessive line breaks. */
export const normalizeResultMarkdown = (content: string): string => {
  const lines = content.split('\n').map((line: string) => line.trim());
  const processedLines: string[] = [];

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (line === '') continue;
    processedLines.push(line);
    if (needsBlankAfter(line, lines[i + 1] || '', i === lines.length - 1)) processedLines.push('');
  }

  return processedLines.join('\n').trim();
};
