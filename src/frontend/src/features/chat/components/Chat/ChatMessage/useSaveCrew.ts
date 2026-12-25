import { useState } from 'react';
import type { GenerationCompleteData } from '../../../types/dispatcher';
import { CrewNameConflictError } from '../../../api/crews';

/** idle → saving → saved (terminal). 'exists' offers Overwrite; error → hint. */
export type SaveState = 'idle' | 'saving' | 'saved' | 'exists' | 'error';

interface UseSaveCrewOptions {
  data: GenerationCompleteData;
  onSaveCrew?: (data: GenerationCompleteData, opts?: { overwrite?: boolean; spaceId?: string }) => Promise<{ id: string; name: string }>;
  selectedSpaceId: string;
  /** True when the crew has at least one agent or task to save. */
  hasItems: boolean;
}

export function useSaveCrew({ data, onSaveCrew, selectedSpaceId, hasItems }: UseSaveCrewOptions) {
  const [saveState, setSaveState] = useState<SaveState>('idle');
  const [savedName, setSavedName] = useState('');

  const canSave = Boolean(onSaveCrew) && hasItems;

  const handleSave = async (overwrite = false) => {
    // The button only renders when canSave (onSaveCrew present) and is disabled
    // while saving/once saved, so re-entry is prevented at the DOM level.
    setSaveState('saving');
    try {
      // Carry the picked Genie space so the saved crew runs against it.
      const result = await onSaveCrew!(data, {
        ...(overwrite ? { overwrite: true } : {}),
        ...(selectedSpaceId ? { spaceId: selectedSpaceId } : {}),
      });
      setSavedName(result.name);
      setSaveState('saved');
    } catch (err) {
      // Name already taken → offer to overwrite instead of a dead-end error.
      setSaveState(err instanceof CrewNameConflictError ? 'exists' : 'error');
    }
  };

  return { saveState, savedName, canSave, handleSave };
}
