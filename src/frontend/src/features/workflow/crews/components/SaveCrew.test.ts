/**
 * SaveCrew's save logic, tested through the real modules it delegates to
 * (`saveCrew/`): the guardrail resolution of task nodes, the stale-crewId
 * recovery of an update, and the chat catalog refresh on every success path.
 */
import { AxiosError } from 'axios';
import type { Node } from 'reactflow';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { CrewService } from '../../../../api/workflow/CrewService';
import { useBuilderCanvasStore } from '../../../../app/sessions/builderCanvasStore';
import { prepareTaskNodeForSave } from './saveCrew/saveCrewPayload';
import { updateCrewByName, updateExistingCrew } from './saveCrew/saveCrewActions';
import { saveCrewFromDialog, type SaveCrewDialogContext } from './saveCrew/saveCrewDialogFlow';

const loadCatalog = vi.hoisted(() => vi.fn(async () => undefined));
vi.mock('../../../../api/workflow/CrewService', () => ({
  CrewService: { saveCrew: vi.fn(), updateCrew: vi.fn(), getCrews: vi.fn(), getCrew: vi.fn() },
}));
vi.mock('../../../chat/store/appStore', () => ({ useAppStore: { getState: () => ({ loadCatalog }) } }));

// ---------------------------------------------------------------------------
// llm_guardrail resolution:
// - config.llm_guardrail !== undefined → use config value (user's explicit choice)
// - otherwise → null (not configured = disabled)
// - top-level node.data.llm_guardrail is the LLM suggestion, NOT the user's active choice
// ---------------------------------------------------------------------------

function taskNode(config: Record<string, unknown> | undefined, data: Record<string, unknown> = {}): Node {
  return { id: 'task-1', type: 'taskNode', position: { x: 0, y: 0 }, data: { ...data, config } };
}

function resolve(config: Record<string, unknown> | undefined, data?: Record<string, unknown>) {
  const saved = prepareTaskNodeForSave(taskNode(config, data));
  return { configGuardrail: saved.data.config.llm_guardrail, topLevelGuardrail: saved.data.llm_guardrail };
}

describe('SaveCrew - llm_guardrail resolution', () => {
  const suggestion = { model: 'suggestion', prompt: 'LLM suggestion' };

  it('should use config value when user explicitly set a guardrail', () => {
    const guardrailObj = { model: 'gpt-4', prompt: 'Validate output' };
    expect(resolve({ llm_guardrail: guardrailObj }, { llm_guardrail: suggestion }).configGuardrail).toEqual(guardrailObj);
  });

  it('should use null when user explicitly disabled guardrail (set to null in config)', () => {
    expect(resolve({ llm_guardrail: null }, { llm_guardrail: suggestion }).configGuardrail).toBeNull();
  });

  it('should NOT fall back to top-level LLM suggestion when config has no guardrail', () => {
    expect(resolve({}, { llm_guardrail: suggestion }).configGuardrail).toBeNull();
  });

  it('should preserve LLM suggestion at top level for UI toggle', () => {
    expect(resolve({}, { llm_guardrail: suggestion }).topLevelGuardrail).toEqual(suggestion);
  });

  it('should handle missing top-level suggestion and missing config gracefully', () => {
    expect(resolve({ llm_guardrail: null })).toEqual({ configGuardrail: null, topLevelGuardrail: null });
    expect(resolve(undefined)).toEqual({ configGuardrail: null, topLevelGuardrail: null });
  });

  it('should use false when config explicitly sets guardrail to false', () => {
    expect(resolve({ llm_guardrail: false }, { llm_guardrail: { model: 'suggestion' } }).configGuardrail).toBe(false);
  });

  it('puts markdown in the config, the top-level value first', () => {
    expect(prepareTaskNodeForSave(taskNode({ markdown: false }, { markdown: true })).data.config.markdown).toBe(true);
    expect(prepareTaskNodeForSave(taskNode({ markdown: true })).data.config.markdown).toBe(true);
    expect(prepareTaskNodeForSave(taskNode({})).data.config.markdown).toBe(false);
  });

  it('leaves non-task nodes untouched', () => {
    const agent: Node = { id: 'agent-1', type: 'agentNode', position: { x: 0, y: 0 }, data: { config: {} } };
    expect(prepareTaskNodeForSave(agent)).toBe(agent);
  });
});

// ---------------------------------------------------------------------------
// Stale-crewId recovery (regression): the tab's persisted crewId can point at
// a crew that no longer exists in the backend (DB reset, deleted elsewhere,
// never persisted). update → 404 used to dead-end every save; the handler
// must fall back to creating the crew and adopt the new id.
// ---------------------------------------------------------------------------

function axiosError(status: number): AxiosError {
  const err = new AxiosError(`Request failed with status code ${status}`);
  err.response = { status, data: { detail: 'Crew not found' } } as AxiosError['response'];
  return err;
}

let tabId: string;
const deps = { setIsSaving: vi.fn(), scheduleTimeout: vi.fn(), setOpen: vi.fn() };

beforeEach(() => {
  vi.clearAllMocks();
  useBuilderCanvasStore.setState({ canvases: [], activeCanvasId: null });
  const store = useBuilderCanvasStore.getState();
  tabId = store.createCanvas('My Crew', 'crew');
  store.updateCanvasNodes(tabId, [{ id: 'agent-1', type: 'agentNode', position: { x: 0, y: 0 }, data: {} }]);
  store.updateCanvasCrewInfo(tabId, 'stale-id', 'My Crew');
});

describe('SaveCrew - stale crewId recovery', () => {
  it('recreates the crew when update returns 404, and the tab adopts the new id', async () => {
    vi.mocked(CrewService.updateCrew).mockRejectedValue(axiosError(404));
    vi.mocked(CrewService.saveCrew).mockResolvedValue({ id: 'new-id', name: 'My Crew' } as never);
    const onSaved = vi.fn();
    vi.spyOn(console, 'warn').mockImplementation(() => {});

    await updateExistingCrew({ tabId, crewId: 'stale-id', onSaved }, deps);

    expect(CrewService.saveCrew).toHaveBeenCalledWith(expect.objectContaining({ name: 'My Crew' }));
    expect(onSaved).toHaveBeenCalledWith({ name: 'My Crew' });
    expect(useBuilderCanvasStore.getState().getCanvas(tabId)?.savedCrewId).toBe('new-id');
  });

  it('returns the updated crew when update succeeds', async () => {
    vi.mocked(CrewService.updateCrew).mockResolvedValue({ id: 'stale-id', name: 'My Crew' } as never);
    const onSaved = vi.fn();

    await updateExistingCrew({ tabId, crewId: 'stale-id', onSaved }, deps);

    expect(CrewService.updateCrew).toHaveBeenCalledWith('stale-id', expect.objectContaining({ name: 'My Crew' }));
    expect(CrewService.saveCrew).not.toHaveBeenCalled();
    expect(onSaved).toHaveBeenCalledWith({ name: 'My Crew' });
  });

  it('rethrows non-404 errors without recreating', async () => {
    const err = axiosError(500);
    vi.mocked(CrewService.updateCrew).mockRejectedValue(err);
    const onError = vi.fn();
    vi.spyOn(console, 'error').mockImplementation(() => {});

    await updateExistingCrew({ tabId, crewId: 'stale-id', onError }, deps);

    expect(onError).toHaveBeenCalledWith(err);
    expect(CrewService.saveCrew).not.toHaveBeenCalled();
    expect(deps.setIsSaving).toHaveBeenLastCalledWith(false);
  });
});

// ---------------------------------------------------------------------------
// Chat catalog refresh (agent-builder saves must surface in the chat-mode
// catalog rail). The rail only reloads on mount/workspace change/chat saves,
// so every success path pushes a refresh through the chat app store:
// update-by-id, update-by-name, and create.
// ---------------------------------------------------------------------------

function dialogContext(overrides: Partial<SaveCrewDialogContext> = {}): SaveCrewDialogContext {
  return {
    name: 'Fresh crew', open: true, isSaving: false, nodes: [], edges: [], activeCanvasId: null,
    settings: { processType: 'sequential', reasoningEnabled: false, reasoningLLM: '', reasoningConfig: {} as never, managerLLM: '' },
    pendingSave: { current: null }, setError: vi.fn(), setIsSaving: vi.fn(), updateCanvasCrewInfo: vi.fn(),
    scheduleTimeout: vi.fn(), close: vi.fn(),
    ...overrides,
  };
}

describe('SaveCrew - chat catalog refresh', () => {
  it('refreshes the catalog after an update by id', async () => {
    vi.mocked(CrewService.updateCrew).mockResolvedValue({ id: 'stale-id', name: 'My Crew' } as never);
    await updateExistingCrew({ tabId, crewId: 'stale-id' }, deps);
    expect(loadCatalog).toHaveBeenCalledOnce();
  });

  it('refreshes the catalog after an update by name', async () => {
    vi.mocked(CrewService.getCrews).mockResolvedValue([{ id: 3, name: 'My Crew' }] as never);
    vi.mocked(CrewService.updateCrew).mockResolvedValue({ id: '3', name: 'My Crew' } as never);
    await updateCrewByName({ tabId, crewName: 'My Crew' }, deps);
    expect(CrewService.updateCrew).toHaveBeenCalledWith('3', expect.objectContaining({ name: 'My Crew' }));
    expect(loadCatalog).toHaveBeenCalledOnce();
  });

  it('refreshes the catalog after creating a crew', async () => {
    vi.mocked(CrewService.saveCrew).mockResolvedValue({ id: 'new-id', name: 'Fresh crew' } as never);
    await saveCrewFromDialog(dialogContext());
    expect(CrewService.saveCrew).toHaveBeenCalledWith(expect.objectContaining({ name: 'Fresh crew' }));
    expect(loadCatalog).toHaveBeenCalledOnce();
  });

  it('does not refresh the catalog when the save fails', async () => {
    vi.mocked(CrewService.saveCrew).mockRejectedValue(new Error('down'));
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const ctx = dialogContext();
    await saveCrewFromDialog(ctx);
    expect(ctx.setError).toHaveBeenCalledWith('down');
    expect(loadCatalog).not.toHaveBeenCalled();
  });
});
