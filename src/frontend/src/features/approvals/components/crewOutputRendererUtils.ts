

/** Heuristic: is the content a full/standalone HTML document (vs Markdown)? */
export const looksLikeHtmlDocument = (raw: string): boolean => {
  const s = (raw || '').trim();
  if (!s) return false;
  return (
    /<!DOCTYPE\s+html/i.test(s) ||
    /<html[\s>]/i.test(s) ||
    /<body[\s>]/i.test(s)
  );
};
