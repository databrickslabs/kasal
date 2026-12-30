/**
 * For the start and end of a Shift+drag on a canvas. The browser reads it as
 * "extend the text selection" too, and while text is selected, Ctrl+C and Ctrl+A
 * belong to that text and not to the nodes.
 */
export const clearTextSelection = (): void => window.getSelection()?.removeAllRanges();
