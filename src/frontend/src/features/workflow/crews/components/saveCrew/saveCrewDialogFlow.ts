/**
 * "Save" in the Save Crew dialog (or a `/save crew <name>` request): decide
 * where the canvas may go, then refuse, hand over to the bound crew's update,
 * or create a new crew.
 */
import type { FormEvent, MutableRefObject } from 'react';
import type { Edge, Node } from 'reactflow';
import { CrewService } from '../../../../../api/workflow/CrewService';
import { useBuilderCanvasStore } from '../../../../../app/sessions/builderCanvasStore';
import type { Crew } from '../../../../../types/workflow/crew';
import type { CanvasSaveCallbacks } from '../../../assistant/utils/saveCanvasToCatalog';
import { resolveCrewSaveTarget } from '../crewSaveTarget';
import { refreshChatCatalog, scheduleCrewSavedEvent } from './saveCrewActions';
import { newCrewPayload, saveErrorMessage, type CrewExecutionSettings } from './saveCrewPayload';

/** The dialog's state at the moment Save was pressed, and what it may change. */
export interface SaveCrewDialogContext {
  name: string;
  open: boolean;
  isSaving: boolean;
  nodes: Node[];
  edges: Edge[];
  activeCanvasId: string | null;
  settings: CrewExecutionSettings;
  /** Callbacks of the programmatic save in progress, answered exactly once. */
  pendingSave: MutableRefObject<CanvasSaveCallbacks | null>;
  setError: (error: string | null) => void;
  setIsSaving: (saving: boolean) => void;
  updateCanvasCrewInfo: (canvasId: string, crewId: string, crewName: string) => void;
  scheduleTimeout: (callback: () => void, delayMs: number) => unknown;
  /** Close the dialog and clear its name and error. */
  close: () => void;
}

function showSaveError(ctx: SaveCrewDialogContext, message: string): void {
  ctx.setError(message);
  // Surface the error in the chat panel
  window.dispatchEvent(new CustomEvent('saveError', { detail: { message } }));
}

/** A bound canvas under another name: tell the user why nothing was saved. */
function refuseSave(ctx: SaveCrewDialogContext, message: string): void {
  ctx.setError(message);
  ctx.pendingSave.current?.onError?.(new Error(message));
  ctx.pendingSave.current = null;
  window.dispatchEvent(new CustomEvent('saveError', { detail: { message } }));
  // A `/save crew <name>` request has no dialog to show the error in:
  // reset, so the next dialog does not open with this name and error.
  if (!ctx.open) ctx.close();
}

/** The bound crew's own name: update it in place (SaveCrew's `updateExistingCrew`). */
function handOverToUpdate(ctx: SaveCrewDialogContext, crewId: string): void {
  const callbacks = ctx.pendingSave.current;
  ctx.pendingSave.current = null;
  window.dispatchEvent(new CustomEvent('updateExistingCrew', {
    detail: { tabId: ctx.activeCanvasId, crewId, onSaved: callbacks?.onSaved, onError: callbacks?.onError },
  }));
  ctx.close();
}

/** Bind the active tab to the crew just created, so the next save updates it. */
function bindActiveTab(ctx: SaveCrewDialogContext, savedCrew: Crew): void {
  if (ctx.activeCanvasId && savedCrew.id) {
    ctx.updateCanvasCrewInfo(ctx.activeCanvasId, savedCrew.id, ctx.name);
  } else {
    console.warn('SaveCrew: Could not update tab crew info - missing activeCanvasId or savedCrew.id');
  }
}

async function createCrew(ctx: SaveCrewDialogContext): Promise<void> {
  ctx.setIsSaving(true);
  try {
    const savedCrew = await CrewService.saveCrew(newCrewPayload(ctx.name, ctx.nodes, ctx.edges, ctx.settings));
    ctx.pendingSave.current?.onSaved?.({ name: savedCrew.name || ctx.name });
    ctx.pendingSave.current = null;
    refreshChatCatalog();
    bindActiveTab(ctx, savedCrew);
    ctx.close();
    // Wait for dialog to fully close before dispatching event
    scheduleCrewSavedEvent(ctx.scheduleTimeout, 'saveCrewComplete', savedCrew.id, ctx.name);
  } catch (error) {
    console.error('SaveCrew: Save failed', error);
    ctx.pendingSave.current?.onError?.(error);
    ctx.pendingSave.current = null;
    showSaveError(ctx, saveErrorMessage(error));
  } finally {
    ctx.setIsSaving(false);
  }
}

/**
 * Save under `ctx.name`. A canvas bound to a catalog crew holds that crew's
 * own rows: never POST a second crew over them, unless that crew is gone
 * (see crewSaveTarget).
 */
export async function saveCrewFromDialog(ctx: SaveCrewDialogContext, e?: FormEvent): Promise<void> {
  if (e) e.preventDefault();
  if (!ctx.name.trim()) {
    ctx.setError('Crew name is required');
    return;
  }
  // Prevent multiple saves while one is in progress
  if (ctx.isSaving) return;

  const tab = ctx.activeCanvasId ? useBuilderCanvasStore.getState().getCanvas(ctx.activeCanvasId) : null;
  ctx.setIsSaving(true);
  const target = await resolveCrewSaveTarget(tab, ctx.name);
  ctx.setIsSaving(false);
  if (target.kind === 'refuse') {
    refuseSave(ctx, target.message);
    return;
  }
  if (target.kind === 'update') {
    handOverToUpdate(ctx, target.crewId);
    return;
  }
  await createCrew(ctx);
}
