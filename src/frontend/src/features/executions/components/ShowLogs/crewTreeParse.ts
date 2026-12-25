import { TREE_CHAR_PATTERN } from './treeChars';

export type CrewTreeLine =
  | { type: 'crew' | 'task' | 'agent'; icon: string; content: string }
  | { type: 'assigned' | 'status'; value: string }
  | { type: 'text'; content: string };

// Leading entity lines, checked in order
const ENTITY_PREFIXES = [
  { prefix: '🚀 Crew:', type: 'crew', icon: '🚀' },
  { prefix: '📋 Task:', type: 'task', icon: '📋' },
  { prefix: '🤖 Agent:', type: 'agent', icon: '🤖' },
] as const;

// Parse one line of a crew tree into its type and content
export const parseCrewTreeLine = (line: string): CrewTreeLine => {
  // Clean content - remove any remaining tree characters and leading brackets
  const cleanContent = line.trim()
    .replace(TREE_CHAR_PATTERN, '')
    .replace(/^[([{|]+/, '') // Remove leading brackets/parentheses
    .trim();

  const entity = ENTITY_PREFIXES.find(({ prefix }) => cleanContent.startsWith(prefix));
  if (entity) {
    return {
      type: entity.type,
      icon: entity.icon,
      content: cleanContent.slice(entity.prefix.length).trim(),
    };
  }
  if (cleanContent.includes('Assigned to:')) {
    const parts = cleanContent.split('Assigned to:');
    return { type: 'assigned', value: parts[1].trim() };
  }
  if (cleanContent.includes('Status:')) {
    const parts = cleanContent.split('Status:');
    return { type: 'status', value: parts[1].trim().replace(TREE_CHAR_PATTERN, '').trim() };
  }
  return { type: 'text', content: cleanContent };
};

// Clean a crew tree block and parse its non-empty lines; null when there are none
export const parseCrewTreeLines = (content: string): CrewTreeLine[] | null => {
  // Super aggressive cleaning of all possible tree characters
  const cleaned = content.replace(TREE_CHAR_PATTERN, ' ').replace(/\s{2,}/g, ' ');

  const lines = cleaned.split('\n').filter(line => line.trim() !== '');
  if (lines.length === 0) return null;

  return lines.map(line => parseCrewTreeLine(line));
};
