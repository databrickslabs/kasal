import { Link } from '@mui/material';
import OpenInNewIcon from '@mui/icons-material/OpenInNew';
import { urlPattern } from '../utils/textProcessing';

// ---------------------------------------------------------------------------
// Security: URL sanitizer
// Blocks dangerous URI schemes that can be used for XSS or data exfiltration
// when embedded in LLM-generated markdown links or images.
// Recommended by Databricks AI Security team (Feb 2026).
// ---------------------------------------------------------------------------
export function sanitizeUrl(uri: string | undefined | null): string {
  if (!uri) return '';
  const u = uri.trim().toLowerCase();
  if (
    u.startsWith('javascript:') ||
    u.startsWith('data:') ||
    u.startsWith('vbscript:')
  ) {
    return '';
  }
  return uri;
}

// Render text with clickable links (plain-text path, not markdown)
export const renderWithLinks = (text: string) => {
  const parts = text.split(urlPattern);
  return parts.map((part, index) => {
    if (part.match(urlPattern)) {
      const safePart = sanitizeUrl(part);
      if (!safePart) return part; // blocked scheme — render as plain text
      return (
        <Link
          key={index}
          href={safePart}
          target="_blank"
          rel="noopener noreferrer"
          sx={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: 0.5,
            color: 'primary.main',
            textDecoration: 'none',
            '&:hover': {
              textDecoration: 'underline'
            }
          }}
        >
          {part}
          <OpenInNewIcon sx={{ fontSize: 16 }} />
        </Link>
      );
    }
    return part;
  });
};
