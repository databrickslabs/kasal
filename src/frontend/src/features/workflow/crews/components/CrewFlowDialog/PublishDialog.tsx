import React, { useMemo } from 'react';
import { Alert, Box, CircularProgress, DialogContent, Stack } from '@mui/material';
import CatalogActionPane from './CatalogActionPane';
import type { PublishableEntity } from '../../../../../types/workflow/publication';
import PublishInputSchema from './PublishInputSchema';
import PublishFlowOutcomes from './PublishFlowOutcomes';
import { deriveInputFields, flowCrewNames, sectionSx } from './publishDialogModel';
import { usePublicationForm } from './hooks/usePublicationForm';
import {
  PublishActions,
  PublishConversationSection,
  PublishDestinationsSection,
  PublishDetailsSection,
  PublishHeader,
} from './PublishDialogSections';

interface PublishDialogProps {
  open: boolean;
  onClose: () => void;
  entityType: PublishableEntity;
  entityId: string;
  /** The crew or flow name, used to seed the external name and description. */
  entityName: string;
  /**
   * The crew's or flow's nodes, used to derive the declared input fields.
   * Omitted, the dialog still publishes — the publisher just adds fields by
   * hand, and a capability with no schema makes every consumer treat all its
   * placeholders as required.
   */
  nodes?: unknown[];
  /** Notifies the catalog so its Published chip updates without a refetch. */
  onChanged?: (published: boolean) => void;
}

/**
 * Publish a crew or flow to external agents.
 *
 * Its own component rather than more surface on CrewFlowDialog, which is already
 * far past the file-size ceiling — and because publication is one self-contained
 * decision with its own state, validation and failure modes.
 */
const PublishDialog: React.FC<PublishDialogProps> = (props) => {
  const { open, onClose, entityType, entityName, nodes } = props;
  const form = usePublicationForm(props);

  // The placeholders actually written into this crew's or flow's text. Derived
  // from the nodes rather than from the saved schema, because the point is to
  // compare the two: a declared field with no placeholder behind it is passed to
  // every run and read by nothing.
  const usedPlaceholders = useMemo(
    () => deriveInputFields(entityType, nodes).map((f) => f.name),
    [entityType, nodes],
  );

  // The crews on this flow's canvas, and which of them nothing else listens to.
  // Read from the nodes rather than the saved config so the list matches what
  // the author is looking at, including crews added since the last save.
  const flowCrews = useMemo(
    () => (entityType === 'flow' ? flowCrewNames(nodes) : []),
    [entityType, nodes],
  );

  return (
    <CatalogActionPane open={open}
      label={`Publish · ${entityName}`} onClose={() => { if (!form.saving) onClose(); }}>
      <PublishHeader entityType={entityType} entityName={entityName} published={Boolean(form.existing)} />

      <DialogContent>
        {form.loading ? (
          <Box sx={{ display: 'flex', justifyContent: 'center', py: 6 }}><CircularProgress size={24} aria-label="Loading publication" /></Box>
        ) : (
          <Stack spacing={2.5}>
            {form.error && <Alert severity="error">{form.error}</Alert>}
            <PublishDetailsSection form={form} entityType={entityType} />
            <PublishDestinationsSection form={form} entityType={entityType} />
            {entityType === 'crew' && <PublishConversationSection form={form} />}
            <Box component="section" aria-label="Publication inputs" sx={sectionSx}>
              <PublishInputSchema fields={form.inputFields} onChange={form.setInputFields} entityLabel={entityType} usedPlaceholders={usedPlaceholders} />
            </Box>
            {entityType === 'flow' && flowCrews.length > 0 && <Box component="section" aria-label="Flow outcomes" sx={sectionSx}>
              <PublishFlowOutcomes crews={flowCrews} outcomes={form.outcomes} onChange={form.setOutcomes} />
            </Box>}
          </Stack>
        )}
      </DialogContent>

      <PublishActions form={form} onClose={onClose} />
    </CatalogActionPane>
  );
};

export default PublishDialog;
