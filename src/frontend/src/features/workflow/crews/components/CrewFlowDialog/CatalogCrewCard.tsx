import { Card, CardContent, Typography } from '@mui/material';
import type { CrewResponse } from '../../../../../types/workflow/crew';
import CrewCatalogActions from './CrewCatalogActions';
import CatalogFeedbackBadge from './CatalogFeedbackBadge';
import { catalogCardSx, countCrewAgents, countCrewTasks } from './catalogCardUtils';
import type { CatalogController } from './hooks/useCatalogController';

/** One crew in the catalog grid. */
export default function CatalogCrewCard({ crew, index, vm }: { crew: CrewResponse; index: number; vm: CatalogController }) {
  const { setOptimizeCrew } = vm;
  return (
    <Card elevation={0}
      sx={catalogCardSx}
      onClick={() => vm.handleCrewSelect(crew.id)}
      onKeyDown={(e) => vm.handleCardKeyDown(e, crew.id, 'crew', index)}
      tabIndex={0}
      ref={index === 0 ? vm.refs.firstCard.crew : undefined}
      data-card-index={`crew-${index}`}
    >
      <CardContent>
        <Typography
          variant="h6"
          component="h2"
          title={crew.name}
          sx={{
            // Two lines then ellipsis: the name is what
            // someone scans for, so it gets the whole card
            // width rather than competing with four icons.
            display: '-webkit-box',
            WebkitLineClamp: 2,
            WebkitBoxOrient: 'vertical',
            overflow: 'hidden',
            lineHeight: 1.3,
            mb: 0.5,
          }}
        >
          {crew.name}
        </Typography>
        <Typography variant="caption" color="text.secondary" display="block">
          {new Date(crew.created_at).toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' })}
        </Typography>
        <CatalogFeedbackBadge crewId={crew.id} vm={vm} />
        <Typography variant="caption" color="text.secondary" display="block">
          Agents: {countCrewAgents(crew)} /
          Tasks: {countCrewTasks(crew)}
        </Typography>
        <CrewCatalogActions
          crew={crew}
          canEdit={vm.canEdit}
          canDelete={vm.canDelete}
          mlflowEnabled={!!vm.mlflowEnabled}
          published={vm.publishedCrewIds.has(String(crew.id))}
          onPublished={isPublished => vm.setPublished('crew', String(crew.id), isPublished)}
          onOptimize={() => setOptimizeCrew(crew)}
          onOpenCopy={() => vm.handleCrewSelect(crew.id, true)}
          onExport={event => vm.handleExportCrew(event, crew)}
          onDelete={event => vm.handleDeleteCrew(event, crew.id)}
        />
      </CardContent>
    </Card>
  );
}
