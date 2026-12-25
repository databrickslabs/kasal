import type { LogEntry } from '../../../../api/execution/ExecutionLogs';
import { stripAnsiEscapes } from './ansiEscapes';
import { TREE_CHAR_PATTERN } from './treeChars';

// Replace `marker`-prefixed text with `replacement`, but only when the marker is present.
const stripPrefix = (text: string, marker: string, pattern: RegExp, replacement: string): string =>
  text.includes(marker) ? text.replace(pattern, replacement).trim() : text;

// Clean the "[CREW] <timestamp> - message" form down to its message.
const stripCrewPrefix = (text: string): string => {
  if (!text.includes('[CREW]')) return text;
  // Extract just the meaningful part of the log after the timestamp
  const match = text.match(/\[CREW\]\s+\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2},\d{3}\s*-\s*(.*)/);
  if (match && match[1]) {
    return match[1].trim();
  }
  return text.replace(/\[CREW\]/g, '').trim();
};

// Remove the redundant backend prefixes (CREW-STDOUT, ENGINE-LOG, CREWAI-LOG, EVENT, CREW).
const stripRedundantPrefixes = (text: string): string => {
  let cleaned = stripPrefix(text, 'INFO - CREW-STDOUT:', /INFO - CREW-STDOUT:\s*/, '');
  // ENGINE-LOG in current runs, CREWAI-LOG in historical runs
  cleaned = stripPrefix(cleaned, 'INFO - ENGINE-LOG:', /INFO - ENGINE-LOG:\s*/, '');
  cleaned = stripPrefix(cleaned, 'INFO - CREWAI-LOG:', /INFO - CREWAI-LOG:\s*/, '');
  cleaned = stripPrefix(cleaned, 'INFO - EVENT-', /INFO - EVENT-/, 'EVENT: ');
  return stripCrewPrefix(cleaned);
};

// Derive the display type from the raw (uncleaned) content.
const detectLogType = (content: string): string => {
  if (content.includes('[LLM-CALL-START]')) return 'LLM-CALL';
  if (content.includes('[DAX Generation]')) return 'DAX-GEN';
  if (content.includes('Error') || content.includes('ERROR') || content.includes('Failed') || content.includes('❌')) return 'ERROR';
  if (content.includes('STDOUT')) return 'INFO'; // STDOUT shown as INFO to avoid redundant display
  if (content.includes('ENGINE-LOG:') || content.includes('CREWAI-LOG:')) return 'API';
  if (content.includes('EVENT-')) return 'EVENT';
  if (content.includes('[CREW]')) return 'CREW';
  if (content.includes('🚀 Crew:')) return 'CREW';
  return 'INFO';
};

// Function to clean and parse log content
export const cleanLogContent = (content: string): { content: string, type: string } => {
  if (!content) return { content: '', type: 'INFO' };

  // First strip ANSI escape sequences including ESC character, then leading brackets
  const stripped = stripAnsiEscapes(content).replace(/^[([{|]+/gm, '').trim();

  // Remove tree characters and collapse the whitespace they leave behind
  const cleanedContent = stripRedundantPrefixes(stripped)
    .replace(TREE_CHAR_PATTERN, ' ')
    .replace(/\s{2,}/g, ' ');

  return { content: cleanedContent, type: detectLogType(content) };
};

// Function to get log type color
export const getLogTypeColor = (type: string): string => {
  switch(type) {
    case 'ERROR': return '#ff5252';
    case 'LLM-CALL': return '#ffab40';
    case 'DAX-GEN': return '#ab47bc'; // Purple for DAX Generation logs
    case 'CREW': return '#42a5f5';
    case 'STDOUT': return '#66bb6a';
    case 'API': return '#7986cb';
    case 'EVENT': return '#ba68c8';
    default: return '#e0e0e0';
  }
};

// Process logs to group related entries and clean content
export const processLogs = (logs: LogEntry[]): LogEntry[] => {
  if (!logs || logs.length === 0) return [];

  // Clean each log entry
  return logs.map(log => {
    const originalContent = log.output || log.content || '';
    const { content, type } = cleanLogContent(originalContent);

    return {
      ...log,
      output: content,
      content,
      logType: type
    };
  });
};
