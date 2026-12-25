import type { ChangeEvent, Dispatch, SetStateAction } from 'react';
import {
  type ImportCounts,
  type ImportedFlow,
  importBulkPayload,
  parseBulkImport,
  saveImportedFlow,
  summarizeImport,
} from './catalogBulkImport';

type SetState<T> = Dispatch<SetStateAction<T>>;

/** Dependencies the import actions need from the dialog. */
export interface ImportActionDeps {
  setLoading: SetState<boolean>;
  setError: SetState<string | null>;
  setImportSuccess: SetState<string | null>;
  loadAgents: () => Promise<void>;
  loadTasks: () => Promise<void>;
  loadCrews: () => Promise<void>;
  loadFlows: () => Promise<void>;
}

/** Imports a single flow file. */
export async function importFlowFile(event: ChangeEvent<HTMLInputElement>, deps: ImportActionDeps): Promise<void> {
  if (!event.target.files || event.target.files.length === 0) return;

  try {
    deps.setLoading(true);
    deps.setError(null);
    deps.setImportSuccess(null);

    const file = event.target.files[0];
    const fileContents = await file.text();
    const flowData = JSON.parse(fileContents) as ImportedFlow;

    // Validate flow data
    if (!flowData.name) {
      throw new Error('Invalid flow data: missing name');
    }

    // Save flow
    await saveImportedFlow(flowData);

    await deps.loadFlows();
    deps.setImportSuccess('Flow imported successfully');

    // Reset file input
    event.target.value = '';
  } catch (err) {
    const error = err as Error;
    console.error('Error importing flow:', error);
    deps.setError(`Failed to import flow: ${error.message}`);
  } finally {
    deps.setLoading(false);
  }
}

/** Reloads whichever lists the import changed, in the same order as before. */
async function reloadImported(counts: ImportCounts, deps: ImportActionDeps): Promise<void> {
  if (counts.agents > 0) await deps.loadAgents();
  if (counts.tasks > 0) await deps.loadTasks();
  if (counts.crews > 0) await deps.loadCrews();
  if (counts.flows > 0) await deps.loadFlows();
}

/** Imports a bulk file (agents, tasks, crews and flows, or a single crew). */
export async function importBulkFile(event: ChangeEvent<HTMLInputElement>, deps: ImportActionDeps): Promise<void> {
  if (!event.target.files || event.target.files.length === 0) return;

  try {
    deps.setLoading(true);
    deps.setError(null);
    deps.setImportSuccess(null);

    const file = event.target.files[0];
    const counts = await importBulkPayload(parseBulkImport(await file.text()));
    await reloadImported(counts, deps);
    deps.setImportSuccess(summarizeImport(counts));

    // Reset file input
    event.target.value = '';
  } catch (err) {
    const error = err as Error;
    console.error('Error bulk importing:', error);
    deps.setError(`Failed to import: ${error.message}`);
  } finally {
    deps.setLoading(false);
  }
}
