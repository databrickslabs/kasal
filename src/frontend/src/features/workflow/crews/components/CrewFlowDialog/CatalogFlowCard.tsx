import { Box, Card, CardContent, IconButton, Tooltip, Typography } from '@mui/material';
import DeleteIcon from '@mui/icons-material/Delete';
import DownloadIcon from '@mui/icons-material/Download';
import EditIcon from '@mui/icons-material/Edit';
import type { FlowResponse } from '../../../../../types/workflow/flow';
import PublishButton from './PublishButton';
import { catalogCardSx } from './catalogCardUtils';
import type { CatalogController } from './hooks/useCatalogController';

/** One flow in the catalog grid. */
export default function CatalogFlowCard({ flow, index, vm }: { flow: FlowResponse; index: number; vm: CatalogController }) {
  const { canEdit, canDelete } = vm;
  return (
    <Card elevation={0}
      sx={catalogCardSx}
      onClick={() => vm.handleFlowSelect(flow.id.toString())}
      onKeyDown={(e) => vm.handleCardKeyDown(e, flow.id, 'flow', index)}
      tabIndex={0}
      ref={index === 0 ? vm.refs.firstCard.flow : undefined}
      data-card-index={`flow-${index}`}
    >
      <CardContent>
        <Box
          sx={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            gap: 1,
            minWidth: 0,
          }}
        >
          <Typography
            variant="h6"
            component="h2"
            title={flow.name}
            sx={{
              display: '-webkit-box',
              WebkitLineClamp: 2,
              WebkitBoxOrient: 'vertical',
              overflow: 'hidden',
              lineHeight: 1.3,
              mb: 0.5,
              width: '100%',
            }}
          >
            {flow.name}
          </Typography>
        </Box>

        <Typography variant="body2" color="text.secondary" sx={{ mt: 1, minHeight: 42, display: '-webkit-box', WebkitLineClamp: 2, WebkitBoxOrient: 'vertical', overflow: 'hidden' }}>
          {(flow.nodes || []).filter(node => node.type === 'crewNode' || node.data?.crewName).map(node => node.data?.crewName || node.data?.label || 'Crew').join(' → ') || 'No crews yet'}
        </Typography>
        <Typography variant="caption" color="text.secondary" display="block" sx={{ mt: 1 }}>
          {new Date(flow.created_at).toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' })}
        </Typography>
        <Typography variant="caption" color="text.secondary" display="block">
          Components: {flow.nodes?.length || 0} /
          Connections: {flow.edges?.length || 0}
        </Typography>
        {/* Actions at the bottom, after the facts — the
            flow name gets the full card width. */}
        <Box
          sx={{
            display: 'flex',
            justifyContent: 'flex-end',
            alignItems: 'center',
            gap: 0.25,
            mt: 1.5,
            pt: 1,
            borderTop: 0,
            borderColor: 'divider',
          }}
        >

          {canEdit && (
            <Tooltip title="Edit on canvas">
              <IconButton
                size="small"
                aria-label={`Edit ${flow.name} on canvas`}
                onKeyDown={(event) => event.stopPropagation()}
                onClick={(e) => vm.handleEditFlow(e, flow.id.toString())}
              >
                <EditIcon fontSize="small" />
              </IconButton>
            </Tooltip>
          )}
          {canEdit && (
            <PublishButton
              entityType="flow"
              entityId={String(flow.id)}
              entityName={flow.name}
              nodes={flow.nodes}
              published={vm.publishedFlowIds.has(String(flow.id))}
              onChanged={(isPublished) =>
                vm.setPublished('flow', String(flow.id), isPublished)
              }
            />
          )}
          <Tooltip title="Export Flow">
            <IconButton
              size="small"
              onClick={(e) => vm.handleExportFlow(e, flow)}
            >
              <DownloadIcon fontSize="small" />
            </IconButton>
          </Tooltip>
          {canDelete && (
            <Tooltip title="Delete Flow">
              <IconButton
                size="small"
                onClick={(e) => vm.handleDeleteFlow(e, flow.id.toString())}
              >
                <DeleteIcon fontSize="small" />
              </IconButton>
            </Tooltip>
          )}
        </Box>
      </CardContent>
    </Card>
  );
}
