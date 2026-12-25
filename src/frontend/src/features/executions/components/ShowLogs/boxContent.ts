import { TREE_CHAR_PATTERN } from './treeChars';

// Extract content from box drawing log message
export const extractBoxContent = (text: string): { title?: string, lines: string[] } => {
  // First clean all box drawing characters
  const cleaned = text.replace(TREE_CHAR_PATTERN, ' ').replace(/\s{2,}/g, ' ');

  const lines = cleaned.split('\n').filter(line => line.trim() !== '');
  let title = '';

  // Extract title from first line
  if (lines.length > 0) {
    title = lines[0].trim();
  }

  // Content lines are all the rest
  const contentLines = lines.slice(1).map(line => line.trim()).filter(Boolean);

  return { title, lines: contentLines };
};

// Split "key: value" lines; null when the line has no colon
export const getKeyValue = (line: string): { key: string, value: string } | null => {
  const match = line.match(/([^:]+):\s*(.*)/);
  return match ? { key: match[1].trim(), value: match[2].trim() } : null;
};

export interface BoxPalette {
  boxColor: string;
  titleColor: string;
  titleBgColor: string;
}

// Pick the box colours from the content: red for errors, blue for crew start, green otherwise
export const getBoxPalette = (text: string): BoxPalette => {
  const isError = text.includes('Error') || text.includes('Failure');
  const isInfo = text.includes('Crew Execution Started');

  if (isError) {
    return { boxColor: '#ff5252', titleColor: '#ff5252', titleBgColor: 'rgba(255, 82, 82, 0.1)' };
  }
  if (isInfo) {
    return { boxColor: '#42a5f5', titleColor: '#42a5f5', titleBgColor: 'rgba(66, 165, 245, 0.1)' };
  }
  return { boxColor: '#4caf50', titleColor: '#66bb6a', titleBgColor: 'rgba(102, 187, 106, 0.1)' };
};
