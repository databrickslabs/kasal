import { useState } from 'react';
import { buildCopyText, ResultDisplayValue } from './resultText';

/** Copies the result's plain text to the clipboard and flags it as copied for two seconds. */
export function useCopyResult(memoizedResult: ResultDisplayValue) {
  const [copied, setCopied] = useState(false);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(buildCopyText(memoizedResult));
      setCopied(true);

      // Reset the copied state after 2 seconds
      setTimeout(() => {
        setCopied(false);
      }, 2000);
    } catch (error) {
      console.error('Failed to copy to clipboard:', error);
      setCopied(false);
    }
  };

  return { copied, copy };
}
