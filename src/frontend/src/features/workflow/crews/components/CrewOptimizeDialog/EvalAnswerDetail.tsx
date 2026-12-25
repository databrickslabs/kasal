import React from 'react';
import { Box, Typography } from '@mui/material';
import DeliverableMarkdown from '../DeliverableMarkdown';

/** Styling for the rendered deliverable: GFM tables stay readable inside the scroll box. */
const DELIVERABLE_SX = {
  border: 1,
  borderColor: 'divider',
  borderRadius: 1,
  p: 1.5,
  maxHeight: 340,
  overflow: 'auto',
  fontSize: 13,
  lineHeight: 1.55,
  '& p': { m: 0, mb: 1 },
  '& h1, & h2, & h3, & h4': { m: 0, mb: 1, fontSize: 14, fontWeight: 600 },
  '& table': {
    borderCollapse: 'collapse',
    width: 'max-content',
    maxWidth: '100%',
    mb: 1,
  },
  '& th, & td': {
    border: 1,
    borderColor: 'divider',
    px: 1,
    py: 0.5,
    textAlign: 'left',
    verticalAlign: 'top',
  },
  '& th': { bgcolor: 'action.hover', fontWeight: 600 },
  '& code': {
    bgcolor: 'action.hover',
    px: 0.5,
    borderRadius: 0.5,
    fontSize: 12,
  },
  '& pre': { overflow: 'auto', m: 0, mb: 1 },
  '& ul, & ol': { m: 0, mb: 1, pl: 2.5 },
  '& a': { wordBreak: 'break-all' },
};

/** The "Answer" label and the rendered deliverable of an evaluation. */
const EvalAnswerDetail: React.FC<{ deliverable: string }> = ({ deliverable }) => (
  <>
    <Typography
      variant="overline"
      sx={{ color: 'text.secondary', letterSpacing: 0.6 }}
    >
      Answer
    </Typography>
    {/* Rendered markdown, not raw text — crew deliverables are
        mostly GFM tables, unreadable as pipe soup. */}
    <Box sx={DELIVERABLE_SX}>
      {deliverable ? (
        <DeliverableMarkdown content={deliverable} />
      ) : (
        <Typography variant="body2" color="text.secondary">
          (empty deliverable)
        </Typography>
      )}
    </Box>
  </>
);

export default EvalAnswerDetail;
