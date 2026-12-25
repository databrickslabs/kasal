/**
 * The saves SaveCrew performs without its dialog: updating the crew a tab is
 * bound to (by id or by name), and what every successful save then updates.
 */
import { CrewService } from '../../../../../api/workflow/CrewService';
import { useBuilderCanvasStore } from '../../../../../app/sessions/builderCanvasStore';
import { useCrewExecutionStore } from '../../../../../store/crewExecution';
import type { Crew, CrewSaveData } from '../../../../../types/workflow/crew';
import { useAppStore as useChatAppStore } from '../../../../chat/store/appStore';
import type { CanvasSaveCallbacks } from '../../../assistant/utils/saveCanvasToCatalog';
import { crewUpdatePayload, dedupeEdges, dedupeNodes, edgesBetween } from './saveCrewPayload';

type ScheduleTimeout = (callback: () => void, delayMs: number) => unknown;

/** Refresh the chat-mode catalog rail so agent-builder saves show up there
 * immediately (the rail otherwise only reloads on mount/workspace change). */
export const refreshChatCatalog = () => {
  void useChatAppStore.getState().loadCatalog();
};

/** Announce a finished save once the dialog has had time to close. */
export function scheduleCrewSavedEvent(
  scheduleTimeout: ScheduleTimeout,
  eventName: 'saveCrewComplete' | 'updateCrewComplete',
  crewId: string,
  crewName: string,
): void {
  scheduleTimeout(() => {
    window.dispatchEvent(new CustomEvent(eventName, { detail: { crewId, crewName } }));
  }, 100);
}

/** Bind the tab to the saved crew, mark it clean, and refresh the chat catalog. */
function markTabSaved(tabId: string, crew: Crew): void {
  const { updateCanvasCrewInfo, markCanvasClean } = useBuilderCanvasStore.getState();
  updateCanvasCrewInfo(tabId, crew.id, crew.name);
  markCanvasClean(tabId);
  refreshChatCatalog();
}

/**
 * A failed update of a crew that is gone recreates it; any other failure is
 * rethrown. The tab's crewId is persisted client-side and can go stale (DB
 * reset, crew deleted elsewhere, id never persisted); a 404 used to dead-end
 * every save. Not async, so the caller awaits the request itself.
 */
function recreateIfGone(crewId: string, payload: CrewSaveData, updateError: unknown): Promise<Crew> {
  const status = (updateError as { response?: { status?: number } })?.response?.status;
  if (status !== 404) throw updateError;
  console.warn(`SaveCrew: crew ${crewId} not found — recreating instead`);
  return CrewService.saveCrew(payload);
}

export interface UpdateExistingCrewDetail extends CanvasSaveCallbacks {
  tabId: string;
  crewId: string;
}

export interface UpdateCrewByNameDetail {
  tabId: string;
  crewName: string;
}

interface UpdateDeps {
  setIsSaving: (saving: boolean) => void;
  scheduleTimeout: ScheduleTimeout;
}

/** `updateExistingCrew`: save the tab's canvas over the crew it is bound to. */
export async function updateExistingCrew(detail: UpdateExistingCrewDetail, deps: UpdateDeps): Promise<void> {
  const { tabId, crewId } = detail;
  try {
    const tab = useBuilderCanvasStore.getState().getCanvas(tabId);
    if (!tab) {
      console.error('SaveCrew: Tab not found for update', tabId);
      return;
    }
    deps.setIsSaving(true);
    const nodes = dedupeNodes(tab.nodes);
    const edges = edgesBetween(dedupeEdges(tab.edges), nodes);
    const payload = crewUpdatePayload(tab.savedCrewName || tab.name, nodes, edges, useCrewExecutionStore.getState());
    let updatedCrew: Crew;
    try {
      updatedCrew = await CrewService.updateCrew(crewId, payload);
    } catch (updateError) {
      updatedCrew = await recreateIfGone(crewId, payload, updateError);
    }
    detail.onSaved?.({ name: updatedCrew.name });
    markTabSaved(tabId, updatedCrew);
    scheduleCrewSavedEvent(deps.scheduleTimeout, 'updateCrewComplete', updatedCrew.id, updatedCrew.name);
  } catch (error) {
    console.error('SaveCrew: Update failed', error);
    detail.onError?.(error);
  } finally {
    deps.setIsSaving(false);
  }
}

/**
 * `updateExistingCrewByName`: save the tab's canvas over the crew with that
 * name. When there is none, or the update fails, the save dialog opens instead.
 */
export async function updateCrewByName(
  detail: UpdateCrewByNameDetail,
  deps: UpdateDeps & { setOpen: (open: boolean) => void },
): Promise<void> {
  const { tabId, crewName } = detail;
  try {
    const tab = useBuilderCanvasStore.getState().getCanvas(tabId);
    if (!tab) {
      console.error('SaveCrew: Tab not found for update by name', tabId);
      return;
    }
    deps.setIsSaving(true);
    const matchingCrew = (await CrewService.getCrews()).find(crew => crew.name === crewName);
    if (!matchingCrew) {
      console.error('SaveCrew: No crew found with name:', crewName);
      deps.setOpen(true);
      return;
    }
    const payload = crewUpdatePayload(crewName, dedupeNodes(tab.nodes), dedupeEdges(tab.edges), useCrewExecutionStore.getState());
    const updatedCrew = await CrewService.updateCrew(matchingCrew.id.toString(), payload);
    markTabSaved(tabId, updatedCrew);
    scheduleCrewSavedEvent(deps.scheduleTimeout, 'updateCrewComplete', updatedCrew.id, updatedCrew.name);
  } catch (error) {
    console.error('SaveCrew: Update by name failed', error);
    deps.setOpen(true);
  } finally {
    deps.setIsSaving(false);
  }
}
