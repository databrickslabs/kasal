import { useEffect, useState } from 'react';
import type { SyntheticEvent } from 'react';

export interface UseCatalogTabOptions {
  open: boolean;
  showOnlyTab?: number;
  initialTab: number;
  kasalFlowEnabled: boolean;
}

/** Active tab and search text for the catalog dialog. */
export function useCatalogTab({ open, showOnlyTab, initialTab, kasalFlowEnabled }: UseCatalogTabOptions) {
  const [tabValue, setTabValue] = useState(initialTab);
  const [searchQuery, setSearchQuery] = useState('');

  // When showing only one tab, always use that tab's value
  useEffect(() => {
    if (showOnlyTab !== undefined) {
      setTabValue(showOnlyTab);
    } else {
      setTabValue(initialTab);
    }
  }, [showOnlyTab, initialTab]);

  // Clear search query when dialog opens or closes
  useEffect(() => {
    if (!open) {
      setSearchQuery('');
    }
  }, [open]);

  // Switch to Plans tab if CrewAI flow is disabled and user is on Flows tab
  useEffect(() => {
    if (!kasalFlowEnabled && tabValue === 3) {
      setTabValue(0);
    }
  }, [kasalFlowEnabled, tabValue]);

  const handleTabChange = (_event: SyntheticEvent, newValue: number) => {
    // Prevent switching to Flows tab if CrewAI flow is disabled
    if (newValue === 3 && !kasalFlowEnabled) {
      return;
    }
    // Only allow tab changes when showing all tabs
    if (showOnlyTab === undefined) {
      setTabValue(newValue);
      // Reset search when changing tabs
      setSearchQuery('');
    }
  };

  return { tabValue, setTabValue, searchQuery, setSearchQuery, handleTabChange };
}
