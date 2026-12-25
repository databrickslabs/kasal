import React from 'react';
import { renderCrewTree } from './CrewTree';
import { renderStyledBox } from './styledBox';
import { renderStyledLogLine } from './styledLine';
import { TREE_CHAR_PATTERN } from './treeChars';

// Content that reads as a result box (errors, failures, start/finish messages)
const isBoxContent = (text: string): boolean =>
  text.includes('Crew Execution Started') || text.includes('Completed') ||
  text.includes('Error') || text.includes('Failure');

// Content that reads as a crew tree (icons and status/assignment lines)
const isCrewTreeContent = (text: string): boolean =>
  text.includes('🚀 Crew:') || text.includes('📋 Task:') ||
  text.includes('🤖 Agent:') || text.includes('Assigned to:') ||
  text.includes('Status:');

// Function to format log content with appropriate styling
export const formatLogContent = (content: string): React.ReactNode => {
  if (!content) return null;

  // First clean any tree characters from the content with a more comprehensive regex
  const cleanedContent = content.replace(TREE_CHAR_PATTERN, ' ').replace(/\s{2,}/g, ' ');

  // Detect based on content patterns, since all box characters are removed
  if (isBoxContent(cleanedContent)) {
    return renderStyledBox(cleanedContent.replace(TREE_CHAR_PATTERN, ' '));
  }

  if (isCrewTreeContent(cleanedContent)) {
    return renderCrewTree(cleanedContent);
  }

  // Style each line on its own
  return (
    <>
      {cleanedContent.split('\n').map((line, i) => (
        <div key={i} style={{ lineHeight: '1.2' }}>
          {renderStyledLogLine(line)}
        </div>
      ))}
    </>
  );
};
