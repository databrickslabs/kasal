import React from 'react';
import { Alert, Box, Button, Collapse, Divider, Stack, Typography } from '@mui/material';
import { ConceptForceGraph } from '../ConceptForceGraph';
import { MemoryOntologyView } from '../MemoryOntologyView';
import { coOccurrenceEdges, importanceColor, type MemoryRecord } from '../memoryData';
import { ALL_RUNS, expansionKey } from './recordsBrowserModel';
import { CategoryBubbleMap } from './CategoryBubbleMap';
import { RecordCard } from './RecordCard';
import { type RecordsBrowserModel } from './useRecordsBrowser';

const RecordCardItems: React.FC<{ browser: RecordsBrowserModel; records: MemoryRecord[] }> = ({
  browser,
  records,
}) => (
  <>
    {records.map((record, idx) => (
      <RecordCard
        key={record.id ?? idx}
        record={record}
        expanded={browser.expandedIds.has(expansionKey(record, idx))}
        onToggleExpanded={() => browser.toggleExpanded(expansionKey(record, idx))}
        onToggleCategory={browser.toggleCategory}
        activeCategories={browser.filters.selectedCategories}
      />
    ))}
  </>
);

/** Records mentioning the pinned concepts, shown under the concept map or graph. */
const PinnedRecordsSection: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Collapse in={browser.filters.selectedCategories.size > 0}>
    <Divider sx={{ my: 2 }} />
    <Typography variant="subtitle2" sx={{ mb: 1 }}>
      Records mentioning pinned concepts
    </Typography>
    <Stack spacing={1.25}>
      <RecordCardItems browser={browser} records={browser.derived.filteredRecords} />
    </Stack>
  </Collapse>
);

const CardsView: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Stack spacing={1.25}>
    {browser.derived.filteredRecords.length === 0 && !browser.loading && (
      <Alert severity="info">
        No records match the current filters.{' '}
        {browser.derived.filtersActive && (
          <Button size="small" onClick={browser.resetFilters}>
            reset
          </Button>
        )}
      </Alert>
    )}
    <RecordCardItems browser={browser} records={browser.derived.filteredRecords} />
  </Stack>
);

const ConceptsView: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Box>
    <CategoryBubbleMap
      categories={browser.derived.categoryStats}
      activeCategories={browser.filters.selectedCategories}
      onToggleCategory={browser.toggleCategory}
    />
    <PinnedRecordsSection browser={browser} />
  </Box>
);

const GraphView: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <Box>
    <ConceptForceGraph
      nodes={browser.derived.categoryStats.map((c) => ({
        id: c.key,
        label: c.label,
        count: c.count,
        avgImportance: c.avgImportance,
      }))}
      edges={coOccurrenceEdges(browser.derived.index)}
      activeIds={browser.filters.selectedCategories}
      onToggleNode={browser.toggleCategory}
      importanceColor={importanceColor}
    />
    <PinnedRecordsSection browser={browser} />
  </Box>
);

const OntologyView: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <MemoryOntologyView
    run={
      browser.selectedRunId && browser.selectedRunId !== ALL_RUNS
        ? { id: browser.selectedRunId, mode: browser.memoryMode, trace: browser.traceFacts }
        : undefined
    }
  />
);

/** The view the toolbar picked: records, concept map, graph or ontology. */
export const RecordsMainPane: React.FC<{ browser: RecordsBrowserModel }> = ({ browser }) => (
  <>
    {browser.viewMode === 'cards' && <CardsView browser={browser} />}
    {browser.viewMode === 'concepts' && <ConceptsView browser={browser} />}
    {browser.viewMode === 'ontology' && <OntologyView browser={browser} />}
    {browser.viewMode === 'graph' && <GraphView browser={browser} />}
  </>
);
