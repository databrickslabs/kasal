import { useEffect, type MutableRefObject } from 'react';
import type { CanvasSaveCallbacks } from '../../../assistant/utils/saveCanvasToCatalog';
import { updateCrewByName, updateExistingCrew } from './saveCrewActions';

export interface SaveCrewEventDeps {
  /** A disabled SaveCrew ignores every request. */
  disabled: boolean;
  scheduleTimeout: (callback: () => void, delayMs: number) => unknown;
  pendingSave: MutableRefObject<CanvasSaveCallbacks | null>;
  setOpen: (open: boolean) => void;
  setName: (name: string) => void;
  setAutoSave: (autoSave: boolean) => void;
  setIsSaving: (saving: boolean) => void;
}

/**
 * `openSaveCrewDialog`: with a suggested name it saves straight away (the
 * callbacks answer the caller); without one it opens the dialog.
 */
function openSaveCrewDialog(event: Event, deps: SaveCrewEventDeps): void {
  const detail = (event as CustomEvent).detail;
  if (detail?.suggestedName) {
    deps.pendingSave.current = detail;
    deps.setName(detail.suggestedName);
    deps.setAutoSave(true);
  } else {
    deps.setOpen(true);
  }
}

/** The window events other parts of the app use to save the canvas as a crew. */
export function useSaveCrewEvents(deps: SaveCrewEventDeps): void {
  const { disabled, scheduleTimeout, pendingSave, setOpen, setName, setAutoSave, setIsSaving } = deps;

  useEffect(() => {
    const current = { disabled, scheduleTimeout, pendingSave, setOpen, setName, setAutoSave, setIsSaving };
    const listeners: Record<string, (event: Event) => void> = {
      openSaveCrewDialog: event => openSaveCrewDialog(event, current),
      updateExistingCrew: event => void updateExistingCrew((event as CustomEvent).detail, current),
      updateExistingCrewByName: event => void updateCrewByName((event as CustomEvent).detail, current),
    };
    const guarded = Object.entries(listeners).map(([type, listener]) => {
      const onEvent = (event: Event) => {
        if (!disabled) listener(event);
      };
      window.addEventListener(type, onEvent);
      return [type, onEvent] as const;
    });
    return () => {
      guarded.forEach(([type, onEvent]) => window.removeEventListener(type, onEvent));
    };
  }, [disabled, scheduleTimeout, pendingSave, setOpen, setName, setAutoSave, setIsSaving]);
}
