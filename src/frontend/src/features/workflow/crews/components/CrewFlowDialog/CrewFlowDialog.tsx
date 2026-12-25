import React, { useId } from 'react';
import { CatalogNavigation } from './CatalogNavigation';
import CatalogSurface from './CatalogSurface';
import CatalogActionPane from './CatalogActionPane';
import CrewOptimizeDialog from '../CrewOptimizeDialog';
import { CrewFlowSelectionDialogProps } from '../../../../../types/workflow/crewflowDialog';
import CatalogDialogBody from './CatalogDialogBody';
import CatalogFileInputs from './CatalogFileInputs';
import { useCatalogController } from './hooks/useCatalogController';

const CrewFlowSelectionDialog: React.FC<CrewFlowSelectionDialogProps> = ({
  open,
  embedded = false,
  onClose,
  onCrewSelect,
  onFlowSelect,
  onAgentSelect,
  onTaskSelect,
  initialTab = 0,
  showOnlyTab,
  hideFlowsTab = false,
}): JSX.Element => {
  const catalogTitleId = useId();
  const vm = useCatalogController({ open, onClose, onCrewSelect, onFlowSelect, onAgentSelect, onTaskSelect, initialTab, showOnlyTab });
  const { optimizeCrew, setOptimizeCrew } = vm;

  return (
    <CatalogNavigation open={open}>
      <CatalogSurface open={open} embedded={embedded} onClose={onClose} titleId={catalogTitleId}
        tab={showOnlyTab ?? (embedded ? initialTab : undefined)} onEntered={vm.handleDialogEntered}>
        <CatalogDialogBody vm={vm} showOnlyTab={showOnlyTab} hideFlowsTab={hideFlowsTab} />
      </CatalogSurface>

      <CatalogFileInputs vm={vm} />

      {open && optimizeCrew && <CatalogActionPane open label={`Optimize · ${optimizeCrew.name}`}
        onClose={() => setOptimizeCrew(null)}>
      <CrewOptimizeDialog embedded
        open={optimizeCrew !== null}
        crewId={optimizeCrew?.id ?? null}
        crewName={optimizeCrew?.name}
        onClose={() => setOptimizeCrew(null)}
      />
      </CatalogActionPane>}

    </CatalogNavigation>
  );
};

export default CrewFlowSelectionDialog;
