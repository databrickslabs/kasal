/**
 * The list editors of the Genie Space Generator selector: join specs, SQL
 * snippets (expressions, measures, filters) and example queries.
 */

import React from 'react';
import { Box, Typography, TextField, Divider, Button, IconButton } from '@mui/material';
import AddIcon from '@mui/icons-material/Add';
import DeleteIcon from '@mui/icons-material/Delete';
import { countSuffix, type SqlMeasure, type SqlSnippet } from './genieSpaceModel';
import type { GenieList, GenieLists } from './useGenieSpaceState';
import { GenieAccordion } from './GenieSpaceSections';

const CARD_SX = {
  display: 'flex', flexDirection: 'column', gap: 1, p: 1.5, border: '1px solid', borderColor: 'divider', borderRadius: 1,
} as const;

const AddButton: React.FC<{ onClick: () => void; disabled: boolean; children: React.ReactNode }> = ({
  onClick,
  disabled,
  children
}) => (
  <Button startIcon={<AddIcon />} onClick={onClick} disabled={disabled} variant="outlined" size="small" sx={{ alignSelf: 'flex-start' }}>
    {children}
  </Button>
);

const DeleteButton: React.FC<{ onClick: () => void; disabled: boolean }> = ({ onClick, disabled }) => (
  <IconButton size="small" onClick={onClick} disabled={disabled}>
    <DeleteIcon fontSize="small" />
  </IconButton>
);

/** A numbered card header ("Join 1") with its delete button. */
const CardHeader: React.FC<{ label: string; onRemove: () => void; disabled: boolean }> = ({ label, onRemove, disabled }) => (
  <Box sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
    <Typography variant="caption" color="text.secondary">{label}</Typography>
    <DeleteButton onClick={onRemove} disabled={disabled} />
  </Box>
);

interface ListSectionProps {
  lists: GenieLists;
  disabled: boolean;
}

export const GenieJoinSpecsSection: React.FC<ListSectionProps> = ({ lists, disabled }) => {
  const { items, add, remove, update } = lists.joinSpecs;
  return (
    <GenieAccordion title={`Join Specs${countSuffix(items.length)}`} defaultExpanded>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
        {items.map((js, i) => (
          <Box key={i} sx={CARD_SX}>
            <CardHeader label={`Join ${i + 1}`} onRemove={() => remove(i)} disabled={disabled} />
            <Box sx={{ display: 'flex', gap: 1 }}>
              <TextField label="Left Table" value={js.left_table} onChange={(e) => update(i, 'left_table', e.target.value)} disabled={disabled} fullWidth size="small" placeholder="catalog.schema.table" />
              <TextField label="Right Table" value={js.right_table} onChange={(e) => update(i, 'right_table', e.target.value)} disabled={disabled} fullWidth size="small" placeholder="catalog.schema.table" />
            </Box>
            <TextField label="Join Condition" value={js.join_condition} onChange={(e) => update(i, 'join_condition', e.target.value)} disabled={disabled} fullWidth size="small" placeholder="left_table.customer_id = right_table.customer_id" />
          </Box>
        ))}
        <AddButton onClick={() => add({ left_table: '', right_table: '', join_condition: '' })} disabled={disabled}>
          Add Join Spec
        </AddButton>
      </Box>
    </GenieAccordion>
  );
};

interface SnippetGroupProps<T extends SqlSnippet> {
  title: string;
  list: GenieList<T>;
  blank: T;
  addLabel: string;
  sqlPlaceholder?: string;
  disabled: boolean;
  /** Extra inputs under the SQL field (the measure instruction). */
  renderExtra?: (item: T, index: number) => React.ReactNode;
}

/** One titled group of SQL snippet cards: display name, delete, SQL, optional extras. */
function SnippetGroup<T extends SqlSnippet>({
  title,
  list,
  blank,
  addLabel,
  sqlPlaceholder,
  disabled,
  renderExtra
}: SnippetGroupProps<T>) {
  const { items, add, remove, update } = list;
  return (
    <Box>
      <Typography variant="body2" sx={{ fontWeight: 600, mb: 1 }}>{title}</Typography>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
        {items.map((item, i) => (
          <Box key={i} sx={CARD_SX}>
            <Box sx={{ display: 'flex', gap: 1, alignItems: 'flex-start' }}>
              <TextField label="Display Name" value={item.display_name} onChange={(e) => update(i, 'display_name', e.target.value)} disabled={disabled} size="small" sx={{ flex: 1 }} />
              <DeleteButton onClick={() => remove(i)} disabled={disabled} />
            </Box>
            <TextField label="SQL" value={item.sql} onChange={(e) => update(i, 'sql', e.target.value)} disabled={disabled} fullWidth multiline minRows={2} size="small" placeholder={sqlPlaceholder} />
            {renderExtra?.(item, i)}
          </Box>
        ))}
        <AddButton onClick={() => add({ ...blank })} disabled={disabled}>{addLabel}</AddButton>
      </Box>
    </Box>
  );
}

export const GenieSqlSnippetsSection: React.FC<ListSectionProps> = ({ lists, disabled }) => {
  const { sqlExpressions, sqlMeasures, sqlFilters } = lists;
  const total = sqlExpressions.items.length + sqlMeasures.items.length + sqlFilters.items.length;
  const measureInstruction = (m: SqlMeasure, i: number) => (
    <TextField label="Instruction" value={m.instruction} onChange={(e) => sqlMeasures.update(i, 'instruction', e.target.value)} disabled={disabled} fullWidth size="small" helperText="Optional natural language guidance for the LLM" />
  );
  return (
    <GenieAccordion title={`SQL Snippets${countSuffix(total)}`}>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 3 }}>
        <SnippetGroup title="Expressions" list={sqlExpressions} blank={{ display_name: '', sql: '' }} addLabel="Add Expression" sqlPlaceholder="SUM(revenue)" disabled={disabled} />

        <Divider />

        <SnippetGroup title="Measures" list={sqlMeasures} blank={{ display_name: '', sql: '', instruction: '' }} addLabel="Add Measure" disabled={disabled} renderExtra={measureInstruction} />

        <Divider />

        <SnippetGroup title="Filters" list={sqlFilters} blank={{ display_name: '', sql: '' }} addLabel="Add Filter" sqlPlaceholder="region = 'EMEA'" disabled={disabled} />
      </Box>
    </GenieAccordion>
  );
};

export const GenieExampleQueriesSection: React.FC<ListSectionProps> = ({ lists, disabled }) => {
  const { items, add, remove, update } = lists.exampleSqls;
  return (
    <GenieAccordion title={`Example Queries${countSuffix(items.length)}`}>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
        <Typography variant="caption" color="text.secondary">
          Provide question + SQL pairs to help Genie understand your data model.
        </Typography>
        {items.map((eq, i) => (
          <Box key={i} sx={CARD_SX}>
            <CardHeader label={`Example ${i + 1}`} onRemove={() => remove(i)} disabled={disabled} />
            <TextField label="Question" value={eq.question} onChange={(e) => update(i, 'question', e.target.value)} disabled={disabled} fullWidth size="small" placeholder="What was total revenue last month?" />
            <TextField label="SQL" value={eq.sql} onChange={(e) => update(i, 'sql', e.target.value)} disabled={disabled} fullWidth multiline minRows={3} size="small" placeholder="SELECT SUM(revenue) FROM ..." />
          </Box>
        ))}
        <AddButton onClick={() => add({ question: '', sql: '' })} disabled={disabled}>
          Add Example Query
        </AddButton>
      </Box>
    </GenieAccordion>
  );
};
