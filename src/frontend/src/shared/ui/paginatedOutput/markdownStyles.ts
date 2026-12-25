/** Markdown styles applied to the PaginatedOutput content area. */

type ThemeLike = { palette: { mode: string } };

const greyFor = (dark: string, light: string) => (theme: ThemeLike) =>
  theme.palette.mode === 'dark' ? dark : light;

export const markdownStyles = {
  '& pre': {
    overflowX: 'auto',
    padding: 1,
    borderRadius: 1,
    backgroundColor: greyFor('grey.800', 'grey.100'),
    fontFamily: 'monospace',
    fontSize: '0.875rem',
  },
  '& code': {
    fontFamily: 'monospace',
    fontSize: '0.875rem',
    backgroundColor: greyFor('grey.800', 'grey.200'),
    padding: '2px 4px',
    borderRadius: '3px',
  },
  '& p': { marginTop: 1, marginBottom: 1 },
  '& ul, & ol': { paddingLeft: 3, marginTop: 1, marginBottom: 1 },
  '& li': { marginTop: 0.5, marginBottom: 0.5 },
  '& blockquote': {
    borderLeft: '4px solid',
    borderColor: 'primary.main',
    paddingLeft: 2,
    marginLeft: 0,
    marginTop: 1,
    marginBottom: 1,
    fontStyle: 'italic',
    color: 'text.secondary',
  },
  '& h1, & h2, & h3, & h4, & h5, & h6': {
    marginTop: 2,
    marginBottom: 1,
    fontWeight: 'bold',
  },
  '& h1': { fontSize: '1.5rem' },
  '& h2': { fontSize: '1.3rem' },
  '& h3': { fontSize: '1.1rem' },
  '& h4': { fontSize: '1rem' },
  '& h5': { fontSize: '0.9rem' },
  '& h6': { fontSize: '0.85rem' },
  '& table': {
    width: '100%',
    borderCollapse: 'collapse',
    marginTop: 1,
    marginBottom: 1,
  },
  '& th, & td': {
    border: '1px solid',
    borderColor: 'divider',
    padding: 1,
    textAlign: 'left',
  },
  '& th': {
    backgroundColor: greyFor('grey.800', 'grey.200'),
    fontWeight: 'bold',
  },
  '& hr': {
    marginTop: 2,
    marginBottom: 2,
    border: 'none',
    borderTop: '1px solid',
    borderColor: 'divider',
  },
  '& a': {
    color: 'primary.main',
    textDecoration: 'none',
    '&:hover': { textDecoration: 'underline' },
  },
};
