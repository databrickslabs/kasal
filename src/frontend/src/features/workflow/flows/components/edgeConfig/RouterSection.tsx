import React from 'react';
import {
  Alert,
  Box,
  Checkbox,
  FormControl,
  FormControlLabel,
  InputLabel,
  Link,
  MenuItem,
  Select,
  Typography,
} from '@mui/material';
import { Add as AddIcon, HelpOutline as HelpOutlineIcon } from '@mui/icons-material';
import ConditionBuilder from '../ConditionBuilder';
import FlowOutputSchema from '../FlowOutputSchema';
import type { EdgeConfigController } from './hooks/useEdgeConfigController';

const NOTICE_SX = { fontSize: '0.75rem', py: 0.5 } as const;

type ControllerProps = { controller: EdgeConfigController };

const RouterSchemaSelect: React.FC<ControllerProps> = ({ controller }) => {
  const { form, schemas, chooseSchema } = controller;
  const { outputContract } = form;
  return (
    <FormControl fullWidth size="small" sx={{ mb: 1.5 }}>
      <InputLabel>Output schema</InputLabel>
      <Select value={form.routerSchema} label="Output schema" onChange={(e) => chooseSchema(e.target.value)}>
        <MenuItem value="" disabled sx={{ fontSize: '0.85rem' }}>
          <em>Select a schema…</em>
        </MenuItem>
        {outputContract && <MenuItem value={outputContract.name}>{outputContract.name} · This flow</MenuItem>}
        {schemas.filter(s => s.name !== outputContract?.name).map((s) => (
          <MenuItem key={s.id} value={s.name} sx={{ fontSize: '0.85rem' }}>{s.name}</MenuItem>
        ))}
        <MenuItem value="__create__" sx={{ color: 'text.primary', fontSize: '0.85rem' }}>
          <AddIcon fontSize="small" sx={{ mr: 1 }} /> Add new schema…
        </MenuItem>
      </Select>
    </FormControl>
  );
};

/** Step 2: condition on a schema variable, once a usable schema is chosen. */
const RouterConditionStep: React.FC<ControllerProps> = ({ controller }) => {
  const { form, update, schemas, schemaSelection } = controller;
  const { selectedSchema, schemaFields } = schemaSelection;
  if (!form.routerSchema) {
    return <Alert severity="info" sx={NOTICE_SX}>Select or create an output schema to route on.</Alert>;
  }
  if (schemas.length > 0 && !selectedSchema) {
    return (
      <Alert severity="warning" sx={NOTICE_SX}>
        Schema &ldquo;{form.routerSchema}&rdquo; isn&apos;t available anymore — pick another above.
      </Alert>
    );
  }
  if (schemaFields.length === 0) {
    return <Alert severity="warning" sx={NOTICE_SX}>This schema has no scalar fields to route on.</Alert>;
  }
  return (
    <Box>
      <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 1 }}>
        <strong>You can route on:</strong> {schemaFields.map((f) => f.label).join(', ')}
      </Typography>
      <ConditionBuilder
        groups={form.routerConditions}
        onChange={(routerConditions) => update({ routerConditions })}
        label=""
        fields={schemaFields}
        helperText="If TRUE → this route activates. If FALSE → route is skipped."
      />
    </Box>
  );
};

interface RouterConfigurationProps extends ControllerProps {
  edgeId: string | undefined;
  sourceCrewName: string;
}

const RouterConfiguration: React.FC<RouterConfigurationProps> = ({ controller, edgeId, sourceCrewName }) => {
  const { localSchema } = controller.schemaSelection;
  const { saveError } = controller.form;
  return (
    <Box sx={{ mt: 1, p: 2, bgcolor: 'action.hover', borderRadius: 1 }}>
      <Typography variant="subtitle2" sx={{ mb: 0.5, fontWeight: 600, color: 'text.primary' }}>
        Router Configuration
      </Typography>
      <Typography variant="caption" color="text.secondary" sx={{ display: 'block', mb: 0.5 }}>
        A crew returns <strong>one structured result</strong> for the whole run. Pick or create the
        output schema for <strong>{sourceCrewName}</strong>, then choose a field to branch on
        (e.g. <code>status == &quot;failed&quot;</code>).
      </Typography>
      <Link
        href="/docs/flow-routing"
        target="_blank"
        rel="noopener noreferrer"
        sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.5, fontSize: '0.75rem', mb: 1.5 }}
      >
        <HelpOutlineIcon sx={{ fontSize: 14 }} /> Learn how routing works
      </Link>
      {/* Step 1: Output schema */}
      <RouterSchemaSelect controller={controller} />
      {localSchema && (
        <FlowOutputSchema
          key={`${edgeId}:${localSchema.task_id}`}
          contract={localSchema}
          onChange={(outputContract) => controller.update({ outputContract })}
        />
      )}
      <RouterConditionStep controller={controller} />
      {saveError && <Alert severity="error" sx={{ ...NOTICE_SX, mt: 1 }}>{saveError}</Alert>}
    </Box>
  );
};

/** The router's default-route toggle and, for a conditional route, its schema and conditions. */
const RouterSection: React.FC<RouterConfigurationProps> = ({ controller, edgeId, sourceCrewName }) => {
  const { form, update } = controller;
  if (form.logicType !== 'ROUTER') return null;
  return (
    <>
      <FormControlLabel
        sx={{ ml: 0 }}
        control={
          <Checkbox size="small" checked={form.isDefaultRoute} onChange={(e) => update({ isDefaultRoute: e.target.checked })} />
        }
        label={<Typography variant="caption">Run this branch when no other route matches</Typography>}
      />
      {!form.isDefaultRoute && (
        <RouterConfiguration controller={controller} edgeId={edgeId} sourceCrewName={sourceCrewName} />
      )}
    </>
  );
};

export default RouterSection;
