import type { Theme } from '@mui/material';

/** Styles for the markdown body of a keyed result value (the `.markdown-body` box). */
export function markdownBodySx(theme: Theme) {
  return {
    '& .markdown-body': {
      fontFamily: theme.typography.fontFamily,
      fontSize: '0.9rem',
      lineHeight: 1.6,
      color: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.87)' : 'rgba(255, 255, 255, 0.87)',
      '& h1, & h2, & h3, & h4, & h5, & h6': {
        color: theme.palette.primary.main,
        fontWeight: 600,
        marginTop: theme.spacing(2),
        marginBottom: theme.spacing(1),
      },
      '& p': {
        marginBottom: theme.spacing(1.5),
      },
      '& ul, & ol': {
        paddingLeft: theme.spacing(2.5),
        marginBottom: theme.spacing(1.5),
      },
      '& li': {
        marginBottom: theme.spacing(0.5),
      },
      '& code': {
        backgroundColor: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.04)' : 'rgba(255, 255, 255, 0.1)',
        padding: theme.spacing(0.25, 0.5),
        borderRadius: 4,
        fontSize: '0.85em',
      },
      '& pre': {
        backgroundColor: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.04)' : 'rgba(255, 255, 255, 0.1)',
        padding: theme.spacing(1.5),
        borderRadius: 4,
        overflow: 'auto',
        '& code': {
          backgroundColor: 'transparent',
          padding: 0,
        },
      },
      '& blockquote': {
        borderLeft: `4px solid ${theme.palette.primary.main}`,
        margin: 0,
        padding: theme.spacing(0.5, 2),
        backgroundColor: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.04)' : 'rgba(255, 255, 255, 0.1)',
      },
      '& a': {
        color: theme.palette.primary.main,
        textDecoration: 'none',
        '&:hover': {
          textDecoration: 'underline',
        },
      },
      '& table': {
        borderCollapse: 'collapse',
        width: '100%',
        marginBottom: theme.spacing(2),
      },
      '& th, & td': {
        border: `1px solid ${theme.palette.divider}`,
        padding: theme.spacing(0.75, 1),
      },
      '& th': {
        backgroundColor: theme.palette.mode === 'light' ? 'rgba(0, 0, 0, 0.04)' : 'rgba(255, 255, 255, 0.1)',
        fontWeight: 600,
      },
    },
  };
}
