import { useEffect, useRef, useState, type FormEvent, type KeyboardEvent } from 'react';
import type { Edge, Node } from 'reactflow';
import { useShallow } from 'zustand/react/shallow';
import { useBuilderCanvasStore } from '../../../../../app/sessions/builderCanvasStore';
import { useUnmountSafeTimeout } from '../../../../../hooks/global/useUnmountSafeTimeout';
import { useCrewExecutionStore } from '../../../../../store/crewExecution';
import type { CanvasSaveCallbacks } from '../../../assistant/utils/saveCanvasToCatalog';
import { saveCrewFromDialog, type SaveCrewDialogContext } from './saveCrewDialogFlow';
import type { CrewExecutionSettings } from './saveCrewPayload';
import { useSaveCrewEvents } from './useSaveCrewEvents';

/** The crew's execution settings, saved with it. */
function useCrewExecutionSettings(): CrewExecutionSettings {
  return useCrewExecutionStore(useShallow(state => ({
    processType: state.processType,
    reasoningEnabled: state.reasoningEnabled,
    reasoningLLM: state.reasoningLLM,
    reasoningConfig: state.reasoningConfig,
    managerLLM: state.managerLLM,
  })));
}

/** Runs the save once a programmatic request (`/save crew <name>`) has set the name. */
function useAutoSave(autoSave: boolean, name: string, setAutoSave: (on: boolean) => void, save: () => Promise<void>) {
  // The latest save, so the effect below runs only when the request changes.
  const saveRef = useRef(save);
  useEffect(() => {
    saveRef.current = save;
  });
  useEffect(() => {
    if (autoSave && name) {
      setAutoSave(false);
      void saveRef.current();
    }
  }, [autoSave, name, setAutoSave]);
}

interface SaveCrewDialogOptions {
  nodes: Node[];
  edges: Edge[];
  disabled: boolean;
}

/** State and handlers of the Save Crew dialog, and the window events that save without it. */
export function useSaveCrewDialog({ nodes, edges, disabled }: SaveCrewDialogOptions) {
  const [open, setOpen] = useState(false);
  const [name, setName] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [isSaving, setIsSaving] = useState(false);
  const [autoSave, setAutoSave] = useState(false);
  const pendingSave = useRef<CanvasSaveCallbacks | null>(null);
  // Cleared on unmount: a bare setTimeout here outlived the component (and,
  // in tests, the jsdom window), which failed CI after every test had passed.
  const scheduleTimeout = useUnmountSafeTimeout();
  const { activeCanvasId, updateCanvasCrewInfo } = useBuilderCanvasStore(useShallow(state => ({
    activeCanvasId: state.activeCanvasId,
    updateCanvasCrewInfo: state.updateCanvasCrewInfo,
  })));
  const settings = useCrewExecutionSettings();

  useSaveCrewEvents({ disabled, scheduleTimeout, pendingSave, setOpen, setName, setAutoSave, setIsSaving });

  const handleClose = () => {
    setOpen(false);
    setName('');
    setError('');
  };
  const context: SaveCrewDialogContext = {
    name, open, isSaving, nodes, edges, activeCanvasId, settings, pendingSave,
    setError, setIsSaving, updateCanvasCrewInfo, scheduleTimeout, close: handleClose,
  };
  const handleSave = (e?: FormEvent) => saveCrewFromDialog(context, e);
  useAutoSave(autoSave, name, setAutoSave, handleSave);

  return {
    open, name, error, setName, handleClose, handleSave,
    handleClickOpen: () => {
      if (!disabled) setOpen(true);
    },
    /** Enter in the name field saves, without also submitting anything around it. */
    handleKeyDown: (e: KeyboardEvent) => {
      if (e.key !== 'Enter') return;
      e.preventDefault();
      e.stopPropagation();
      void handleSave();
    },
  };
}
