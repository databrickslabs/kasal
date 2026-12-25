import { Box, Typography } from '@mui/material';
import { ThumbDown, ThumbUp } from './CatalogFeedbackIcons';
import type { CatalogController } from './hooks/useCatalogController';

/** Thumbs counts for a crew card, expanding to the written comments on click. */
export default function CatalogFeedbackBadge({ crewId, vm }: { crewId: string; vm: CatalogController }) {
  const fb = vm.feedbackSummary[crewId];
  if (!fb || (fb.up === 0 && fb.down === 0)) return null;
  const open = vm.feedbackOpenFor === crewId;
  const comments = (vm.feedbackComments[crewId] || []).filter((c) => c.comment);
  return (
    // Stop ALL clicks here from bubbling to the card's
    // load-crew handler — otherwise expanding/reading the
    // feedback loaded the crew and closed the dialog.
    <Box sx={{ mt: 0.5 }} onClick={(e) => e.stopPropagation()}>
      <Box
        onClick={(e) => vm.toggleFeedback(e, crewId)}
        sx={{ display: 'inline-flex', alignItems: 'center', gap: 1.25, cursor: 'pointer' }}
        title="User feedback from chat — click for details"
        data-testid={`crew-feedback-${crewId}`}
      >
        <Box sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.5, color: 'success.main' }}>
          <ThumbUp filled />
          <Typography variant="caption" sx={{ fontWeight: 600 }}>{fb.up}</Typography>
        </Box>
        <Box sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.5, color: fb.down > 0 ? 'error.main' : 'text.secondary' }}>
          <ThumbDown filled={fb.down > 0} />
          <Typography variant="caption" sx={{ fontWeight: 600 }}>{fb.down}</Typography>
        </Box>
      </Box>
      {open && (
        <Box sx={{ mt: 0.5, pl: 1, borderLeft: '2px solid', borderColor: 'divider' }}>
          {comments.length === 0 ? (
            <Typography variant="caption" color="text.secondary" display="block">
              No written feedback yet.
            </Typography>
          ) : (
            comments.map((c) => (
              <Box key={c.id} sx={{ display: 'flex', alignItems: 'flex-start', gap: 0.5, mb: 0.25, color: c.rating === 'down' ? 'error.main' : 'success.main' }}>
                {c.rating === 'down' ? <ThumbDown /> : <ThumbUp />}
                <Typography variant="caption" color="text.secondary">
                  “{c.comment}”{c.group_email ? ` — ${c.group_email}` : ''}
                </Typography>
              </Box>
            ))
          )}
        </Box>
      )}
    </Box>
  );
}
