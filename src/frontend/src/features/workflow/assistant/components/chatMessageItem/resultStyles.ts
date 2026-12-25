/** Styling for the final answer text: plain content on the chat's default
 *  background — no border, no card chrome — with compact markdown typography. */
export const resultTextSx = {
  py: 0.5,
  maxWidth: '100%',
  width: '100%',
  boxSizing: 'border-box',
  color: 'text.primary',
  // Override markdown default spacing for compact display
  '& h1, & h2, & h3': {
    marginTop: '0.75em',
    marginBottom: '0.5em',
    fontSize: '1.1em',
    fontWeight: 600,
  },
  '& h4, & h5, & h6': {
    marginTop: '0.5em',
    marginBottom: '0.25em',
    fontSize: '1em',
    fontWeight: 600,
  },
  '& p': {
    margin: '0.4em 0',
    lineHeight: 1.4,
  },
  '& ul, & ol': {
    margin: '0.4em 0',
    paddingLeft: '1.5em',
  },
  '& li': {
    margin: '0.2em 0',
    lineHeight: 1.4,
  },
  '& li p': {
    margin: 0,
    display: 'inline',
  },
  '& > *:first-of-type': {
    marginTop: 0,
  },
  '& > *:last-child': {
    marginBottom: 0,
  },
  // Remove empty paragraphs
  '& p:empty': {
    display: 'none',
  },
  // Compact line height
  lineHeight: 1.5,
} as const;
