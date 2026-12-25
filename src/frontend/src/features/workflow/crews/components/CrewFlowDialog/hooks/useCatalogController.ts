import { useState } from 'react';
import { useFlowConfigStore } from '../../../../../../store/flowConfig';
import { usePublicationStore } from '../../../../../../store/publication';
import { usePermissions } from '../../../../../../hooks/usePermissions';
import { useMLflowEnabled } from '../../../../../../hooks/global/useMLflowEnabled';
import type { CrewResponse } from '../../../../../../types/workflow/crew';
import type { CrewFlowSelectionDialogProps } from '../../../../../../types/workflow/crewflowDialog';
import { sortCatalogBy } from '../catalogCardUtils';
import { useCatalogTab } from './useCatalogTab';
import { useCatalogFeedback } from './useCatalogFeedback';
import { useCatalogLists } from './useCatalogLists';
import { useCatalogSelection } from './useCatalogSelection';
import { useCatalogRefs } from './useCatalogRefs';
import { useCatalogActions } from './useCatalogActions';
import { useCatalogKeyboard } from './useCatalogKeyboard';

export interface CatalogControllerOptions {
  open: boolean;
  onClose: () => void;
  onCrewSelect: CrewFlowSelectionDialogProps['onCrewSelect'];
  onFlowSelect: CrewFlowSelectionDialogProps['onFlowSelect'];
  onAgentSelect?: CrewFlowSelectionDialogProps['onAgentSelect'];
  onTaskSelect?: CrewFlowSelectionDialogProps['onTaskSelect'];
  initialTab: number;
  showOnlyTab?: number;
}

/**
 * Everything the catalog views read and call. The dialog composes the feature
 * hooks here; the views take this object as `vm`.
 */
export function useCatalogController(options: CatalogControllerOptions) {
  const { open, onClose, onCrewSelect, onFlowSelect, onAgentSelect, onTaskSelect, initialTab, showOnlyTab } = options;
  const kasalFlowEnabled = useFlowConfigStore(state => state.kasalFlowEnabled);
  // Operators may run what is in the catalog, not change it (see CrewCatalogActions).
  const { canEdit, canDelete } = usePermissions();
  // Optimization writes prompt versions to an MLflow registry, so the action is
  // withheld when MLflow is off rather than offered and then failing.
  const mlflowEnabled = useMLflowEnabled();
  const [optimizeCrew, setOptimizeCrew] = useState<CrewResponse | null>(null);
  // Publication state lives in a store because the standalone FlowDialog draws
  // the same marker: two local copies is how a flow published in one view still
  // looks unpublished in the other.
  const publishedCrewIds = usePublicationStore((s) => s.publishedCrewIds);
  const publishedFlowIds = usePublicationStore((s) => s.publishedFlowIds);
  const setPublished = usePublicationStore((s) => s.setPublished);
  const [catalogSort, setCatalogSort] = useState('recent');

  const tab = useCatalogTab({ open, showOnlyTab, initialTab, kasalFlowEnabled });
  const feedback = useCatalogFeedback();
  const lists = useCatalogLists({ open, tabValue: tab.tabValue, kasalFlowEnabled, setFeedbackSummary: feedback.setFeedbackSummary });
  const selection = useCatalogSelection({ open, agents: lists.agents, tasks: lists.tasks, onAgentSelect, onTaskSelect, onClose });
  const refs = useCatalogRefs();
  const actions = useCatalogActions({ lists, selection, refs, onClose, onCrewSelect, onFlowSelect });
  const keyboard = useCatalogKeyboard({ tabValue: tab.tabValue, lists, refs, openActions: actions, setSearchQuery: tab.setSearchQuery });

  return {
    ...tab, ...feedback, ...lists, ...selection, ...actions, ...keyboard,
    refs, kasalFlowEnabled, canEdit, canDelete, mlflowEnabled,
    optimizeCrew, setOptimizeCrew, publishedCrewIds, publishedFlowIds, setPublished,
    catalogSort, setCatalogSort, sortCatalog: sortCatalogBy(catalogSort),
  };
}

export type CatalogController = ReturnType<typeof useCatalogController>;
