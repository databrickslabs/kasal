/**
 * The crew/flow catalog dialog, and the flow selection dialog.
 */
import React from 'react';
import { CrewFlowSelectionDialog } from '../../../features/workflow/crews/components/CrewFlowDialog/index';
import type { CatalogDialogsState } from './hooks/useCatalogDialogs';

type CatalogDialogProps = React.ComponentProps<typeof CrewFlowSelectionDialog>;

interface CatalogDialogsProps {
  embedded: boolean;
  hideFlowsTab: boolean;
  catalog: CatalogDialogsState;
  onAgentSelect: CatalogDialogProps['onAgentSelect'];
  onTaskSelect: CatalogDialogProps['onTaskSelect'];
}

const CatalogDialogs: React.FC<CatalogDialogsProps> = ({ embedded, hideFlowsTab, catalog, onAgentSelect, onTaskSelect }) => (
  <>
    <CrewFlowSelectionDialog embedded={embedded}
      open={catalog.catalogDialog.open}
      onClose={catalog.catalogDialog.onClose}
      onCrewSelect={catalog.handleCrewSelect}
      onFlowSelect={catalog.handleFlowSelect}
      onAgentSelect={onAgentSelect}
      onTaskSelect={onTaskSelect}
      initialTab={catalog.catalogDialog.initialTab}
      showOnlyTab={catalog.catalogDialog.showOnlyTab}
      hideFlowsTab={hideFlowsTab}
    />

    {/* Flow Selection Dialog */}
    <CrewFlowSelectionDialog embedded={embedded}
      open={catalog.flowDialog.open}
      onClose={catalog.flowDialog.onClose}
      onCrewSelect={catalog.handleCrewSelect}
      onFlowSelect={catalog.handleFlowSelect}
      onAgentSelect={onAgentSelect}
      onTaskSelect={onTaskSelect}
      initialTab={1} // Set to Flows tab
      hideFlowsTab={hideFlowsTab}
    />
  </>
);

export default CatalogDialogs;
