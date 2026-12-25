import type { KeyboardEvent as ReactKeyboardEvent } from 'react';
import {
  type CatalogCardType,
  cardNavigationTarget,
  focusCatalogCard,
  focusFirstCardForTab,
} from '../catalogKeyboardNav';
import type { useCatalogLists } from './useCatalogLists';
import type { useCatalogRefs } from './useCatalogRefs';

export interface UseCatalogKeyboardOptions {
  tabValue: number;
  lists: ReturnType<typeof useCatalogLists>;
  refs: ReturnType<typeof useCatalogRefs>;
  openActions: { handleCrewSelect: (crewId: string) => Promise<void>; handleFlowSelect: (flowId: string) => Promise<void> };
  setSearchQuery: (query: string) => void;
}

/** Keyboard handling for the catalog: card arrows, dialog shortcuts, and the search box. */
export function useCatalogKeyboard({ tabValue, lists, refs, openActions, setSearchQuery }: UseCatalogKeyboardOptions) {
  const countFor = (type: CatalogCardType): number => ({
    crew: lists.crews.length,
    flow: lists.flows.length,
    agent: lists.agents.length,
    task: lists.tasks.length,
  })[type];

  const handleCardKeyDown = (e: ReactKeyboardEvent, id: string, type: CatalogCardType, index: number) => {
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      if (type === 'crew') {
        void openActions.handleCrewSelect(id);
      } else {
        void openActions.handleFlowSelect(id.toString());
      }
      return;
    }
    const target = cardNavigationTarget(e.key, index, countFor(type), window.innerWidth);
    if (target === undefined) return;
    e.preventDefault();
    focusCatalogCard(type, target);
  };

  // Handle keyboard shortcuts at the dialog level
  const handleDialogKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>) => {
    // Skip shortcuts if an input field is active
    if (
      document.activeElement instanceof HTMLInputElement ||
      document.activeElement instanceof HTMLTextAreaElement
    ) {
      return;
    }

    // When user presses '/' (forward slash) focus the search input
    if (event.key === '/' && refs.searchInput.current) {
      event.preventDefault();
      refs.searchInput.current.focus();
    }

    // When user presses 'f', focus the first card
    if (event.key === 'f') {
      event.preventDefault();
      focusFirstCardForTab(tabValue, refs.firstCard);
    }
  };

  const handleSearchKeyDown = (e: ReactKeyboardEvent<HTMLDivElement>) => {
    // Only handle Tab and Escape, let all other typing happen normally
    if (e.key === 'Tab' && !e.shiftKey) {
      // When Tab is pressed in the search box, move focus to the first card
      e.preventDefault();
      focusFirstCardForTab(tabValue, refs.firstCard);
    } else if (e.key === 'Escape') {
      setSearchQuery('');
    }
    // All other keys should work normally for typing
  };

  // Focus management when dialog opens: focus only the search box
  const handleDialogEntered = () => {
    setTimeout(() => {
      if (refs.searchInput.current) {
        refs.searchInput.current.focus();
      }
    }, 150);
  };

  return { handleCardKeyDown, handleDialogKeyDown, handleSearchKeyDown, handleDialogEntered };
}
