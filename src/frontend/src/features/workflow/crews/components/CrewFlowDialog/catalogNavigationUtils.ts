import { createContext, useContext } from 'react';

export const CatalogNavigationContext = createContext<{
  action: CatalogAction | null;
  openAction: (action: CatalogAction) => void;
  releaseAction: (host: HTMLElement) => void;
} | null>(null);

export const useCatalogNavigation = () => useContext(CatalogNavigationContext);

export interface CatalogAction {
  label: string;
  host: HTMLElement;
  onClose: () => void;
}
