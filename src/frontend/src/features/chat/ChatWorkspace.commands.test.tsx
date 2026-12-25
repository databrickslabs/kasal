/**
 * ChatWorkspace component tests: the local slash commands handled by
 * handleSend (/clear, /dismiss, /jobs, /stop, /refine, /save) and refining
 * from the preview pane. Shared mocks: ChatWorkspace.testUtils.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { h, resetChatWorkspaceHarness, send, startGen } from './ChatWorkspace.testUtils';

// The module mocks every ChatWorkspace test file needs. Their state lives in
// ChatWorkspace.testUtils (`h`); `mocks` holds one factory per mocked module.
const { mocks } = await vi.hoisted(() => import('./ChatWorkspace.testUtils'));
vi.mock('../../app/sessions/sessionStore', () => mocks.sessionStore());
vi.mock('./store/executionStore', () => mocks.executionStore());
vi.mock('./store/appStore', () => mocks.appStore());
vi.mock('../../store/models', () => mocks.modelsStore());
vi.mock('../../store/theme', () => mocks.themeStore());
vi.mock('./hooks/useDispatcher', () => mocks.dispatcher());
vi.mock('./hooks/useExecutionStream', () => mocks.executionStream());
vi.mock('./utils/generationStreamManager', () => mocks.generationStreamManager());
vi.mock('./api/executions', () => mocks.executionsApi());
vi.mock('./api/crews', () => mocks.crewsApi());
vi.mock('./persistence/sessionApi', () => mocks.sessionApi());
vi.mock('./components/Preview/PreviewPanel', () => mocks.previewPanel());
vi.mock('./utils/preview', () => mocks.preview());
vi.mock('./components/Chat/ChatContainer', () => mocks.chatContainer());
vi.mock('../../utils/variableDetector', () => mocks.variableDetector());
vi.mock('./utils/crewConfigBuilder', () => mocks.crewConfigBuilder());

import ChatWorkspace from './ChatWorkspace';
import { buildCrewConfigFromGenerated } from './utils/crewConfigBuilder';

// Unmount every rendered ChatWorkspace between tests. Without this, a prior test's
// component stays mounted and its async reconnect effect can fire startExecution on
// the next test's shared mock — polluting the reconnect assertions (got 2× not 1×).
afterEach(() => cleanup());
beforeEach(resetChatWorkspaceHarness);

const mockedBuildGenerated = buildCrewConfigFromGenerated as unknown as ReturnType<typeof vi.fn>;

describe('ChatWorkspace — /clear, /dismiss and /jobs', () => {
  it('/clear clears messages and resets', async () => {
    render(<ChatWorkspace />);
    await send('/clear');
    expect(h.session.clearMessages).toHaveBeenCalled();
    expect(h.exec.resetForSession).toHaveBeenCalled();
  });

  it('/dismiss and /close reset the session', async () => {
    render(<ChatWorkspace />);
    await send('/dismiss');
    await send('/close');
    expect(h.exec.resetForSession).toHaveBeenCalled();
  });

  it('/jobs lists executions (empty and populated)', async () => {
    render(<ChatWorkspace />);
    await send('/jobs');
    expect(h.listExecutions).toHaveBeenCalled();
    h.listExecutions.mockResolvedValue([{ job_id: 'abcdef12', status: 'completed', created_at: new Date().toISOString() }]);
    await send('/list jobs');
    expect(h.session.addMessage).toHaveBeenCalled();
  });

  it('/jobs reports an error when listing fails', async () => {
    h.listExecutions.mockRejectedValue(new Error('list fail'));
    render(<ChatWorkspace />);
    await send('/jobs');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('list fail'));
  });

  it('/jobs renders rows using id / unknown / dash fallbacks', async () => {
    h.listExecutions.mockResolvedValue([{ id: 'fallbackid123' }, {}]);
    render(<ChatWorkspace />);
    await send('/jobs');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('unknown'));
  });

  it('/jobs reports a generic error on a non-Error rejection', async () => {
    h.listExecutions.mockRejectedValue('list-str');
    render(<ChatWorkspace />);
    await send('/jobs');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to list executions'));
  });
});

describe('ChatWorkspace — /stop', () => {
  it('/stop <id> stops; /stop without id shows usage', async () => {
    h.exec.activeExecution = { jobId: 'job-77', status: 'running' };
    render(<ChatWorkspace />);
    await send('/stop job-77');
    expect(h.stopExecution).toHaveBeenCalledWith('job-77');
    h.session.addMessage.mockClear();
    await send('/stop'); // bare command, no id -> usage
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Usage'));
  });

  it('/stop reports a failure when it throws', async () => {
    h.stopExecution.mockRejectedValue(new Error('nope'));
    render(<ChatWorkspace />);
    await send('/stop job-5');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('nope'));
  });

  it('/stop stops the matching active execution stream', async () => {
    h.exec.activeExecution = { jobId: 'job-match', status: 'running' };
    render(<ChatWorkspace />);
    await send('/stop job-match');
    expect(h.stopExecution).toHaveBeenCalledWith('job-match');
    expect(h.exec.updateExecutionStatus).toHaveBeenCalledWith('stopped');
  });

  it('/stop matches by jobId prefix, and ignores a non-matching active execution', async () => {
    h.exec.activeExecution = { jobId: 'job-prefix-123', status: 'running' };
    render(<ChatWorkspace />);
    await send('/stop job-prefix'); // startsWith arm (not strict equality)
    expect(h.exec.updateExecutionStatus).toHaveBeenCalledWith('stopped');
    h.exec.activeExecution = { jobId: 'totally-different', status: 'running' };
    h.exec.updateExecutionStatus = vi.fn();
    await send('/stop nomatch'); // neither equals nor prefixes -> no status change
    expect(h.exec.updateExecutionStatus).not.toHaveBeenCalled();
  });

  it('/stop reports a generic error on a non-Error rejection', async () => {
    h.stopExecution.mockRejectedValue('stop-str');
    render(<ChatWorkspace />);
    await send('/stop job-x');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to stop'));
  });
});

describe('ChatWorkspace — /refine', () => {
  it('/refine runs an editor crew on the current artifact', async () => {
    const artifact = '<html><body>old</body></html>';
    h.exec.previewContent = { type: 'ui', data: artifact };
    render(<ChatWorkspace />);
    await send('/refine make the header blue');
    expect(h.session.addMessage).toHaveBeenCalledWith('user', 'Refine: make the header blue');
    // The refine run gets its own activity section, anchored by this trace
    // entry right under the Refine message (above the eventual result).
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({
        resultType: 'trace',
        resultData: expect.objectContaining({
          label: 'Refining artifact',
          sublabel: 'make the header blue',
          kind: 'event',
        }),
      }),
    );
    expect(h.createExecution).toHaveBeenCalled();
    // The editor agent is pinned to the selected model (avoids the gpt-4o default
    // that fails with no OpenAI key); the crew-level model arg is set too.
    const [agents, tasks, model, , inputs] = mockedBuildGenerated.mock.calls.at(-1) as [
      Array<{ llm?: string; memory?: boolean; allow_delegation?: boolean }>,
      Array<{ description: string }>,
      string | undefined,
      unknown,
      Record<string, string> | undefined,
    ];
    expect(model).toBe('m1');
    expect(agents[0].llm).toBe('m1');
    // A refine is a single-shot edit: memory off (skips the memory
    // search/save flow) and no delegation keeps it to one lightweight pass.
    expect(agents[0].memory).toBe(false);
    expect(agents[0].allow_delegation).toBe(false);
    // The instruction + artifact are passed as inputs and referenced via
    // {instruction}/{artifact} placeholders — NOT inlined. Inlining an artifact
    // whose HTML/JS contains a brace token (e.g. `${spread}` -> `{spread}`) makes
    // CrewAI's {var} interpolation fail ("template variable not found").
    expect(inputs).toEqual({ instruction: 'make the header blue', artifact });
    expect(tasks[0].description).toContain('{instruction}');
    expect(tasks[0].description).toContain('{artifact}');
    expect(tasks[0].description).not.toContain(artifact);
    // The refine preserves the existing preview + history (continuation, not a
    // fresh run that would wipe the artifact lineage).
    expect(h.exec.startExecution).toHaveBeenCalledWith('job-1', 's1', { preservePreview: true });
  });

  it('/refine with no instruction shows usage', async () => {
    render(<ChatWorkspace />);
    await send('/refine');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Usage'));
  });
});

describe('ChatWorkspace — /refine artifact lookup', () => {
  it('/refine falls back to the persisted preview when none is live', async () => {
    h.exec.previewContent = null;
    h.getSessionPreview.mockResolvedValue({ type: 'ui', data: '<html>stored</html>' });
    render(<ChatWorkspace />);
    await send('/refine tweak it');
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('/refine with no artifact tells the user to run a crew first', async () => {
    h.exec.previewContent = null;
    h.getSessionPreview.mockResolvedValue(null);
    render(<ChatWorkspace />);
    await send('/refine improve this');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('no result to refine'));
    expect(h.createExecution).not.toHaveBeenCalled();
  });

  it('refining with no artifact and no current session tells the user to run a crew first', async () => {
    // No live preview AND no session id -> handleRefine skips the persisted-preview
    // lookup (sid is falsy) and reports there is nothing to refine.
    h.exec.previewContent = null;
    h.session.currentSessionId = null;
    render(<ChatWorkspace />);
    await send('/refine do it');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('no result to refine'));
    expect(h.getSessionPreview).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — /refine model and activity label', () => {
  it('/refine omits the agent llm when no model is selected', async () => {
    const prevModel = h.app.selectedModel;
    h.app.selectedModel = '';
    h.exec.previewContent = { type: 'ui', data: '<html><body>old</body></html>' };
    try {
      render(<ChatWorkspace />);
      await send('/refine make it pop');
      const [agents] = mockedBuildGenerated.mock.calls.at(-1) as [Array<{ llm?: string }>];
      expect(agents[0].llm).toBeUndefined();
    } finally {
      h.app.selectedModel = prevModel;
    }
  });

  it('/refine truncates long instructions in the activity sublabel', async () => {
    const long = 'x'.repeat(100);
    h.exec.previewContent = { type: 'ui', data: '<p>old</p>' };
    render(<ChatWorkspace />);
    await send(`/refine ${long}`);
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      '',
      expect.objectContaining({
        resultType: 'trace',
        resultData: expect.objectContaining({ sublabel: `${'x'.repeat(77)}…` }),
      }),
    );
  });
});

describe('ChatWorkspace — refining from the preview pane', () => {
  it('refines via the preview pane onRefine handler', async () => {
    h.exec.previewContent = { type: 'ui', data: '<html><body>x</body></html>' };
    h.exec.previewPaneOpen = true;
    h.exec.previewOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('preview-refine')); });
    expect(h.createExecution).toHaveBeenCalled();
  });

  it('applies a deterministic restyle via the preview pane onStyleChange handler', async () => {
    h.exec.previewContent = { type: 'ui', data: '{"messages":[]}' };
    h.exec.previewPaneOpen = true;
    h.exec.previewOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('preview-restyle')); });
    expect(h.exec.updatePreviewData).toHaveBeenCalledWith('{"restyled":true}');
  });

  it('refining via the preview pane with an empty instruction is a no-op', async () => {
    (globalThis as { __refineMsg?: string }).__refineMsg = '   ';
    h.exec.previewContent = { type: 'ui', data: 'x' };
    h.exec.previewPaneOpen = true;
    h.exec.previewOwnerSessionId = 's1';
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('preview-refine')); });
    expect(h.createExecution).not.toHaveBeenCalled();
  });
});

describe('ChatWorkspace — /save', () => {
  it('/save tells the user when there is no generated crew yet', async () => {
    render(<ChatWorkspace />);
    await send('/save');
    expect(h.saveGeneratedCrew).not.toHaveBeenCalled();
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('no generated crew to save'),
    );
  });

  it('/save persists the last generated crew and confirms by name', async () => {
    render(<ChatWorkspace />);
    // a generation completes → becomes the /save target
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    await send('/save');
    expect(h.saveGeneratedCrew).toHaveBeenCalledWith({ agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }, undefined, expect.anything());
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('Saved **Saved Crew** to the catalog'),
    );
  });

  it('/save <name> passes the explicit name through', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    await send('/save Oil Crew');
    expect(h.saveGeneratedCrew).toHaveBeenCalledWith(expect.anything(), 'Oil Crew', expect.anything());
  });

  it('saves a crew via the card bookmark (onSaveCrew handler)', async () => {
    render(<ChatWorkspace />);
    await act(async () => { fireEvent.click(screen.getByTestId('cc-save')); });
    expect(h.saveGeneratedCrew).toHaveBeenCalledWith({ agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }, undefined, expect.anything());
  });
});

describe('ChatWorkspace — /save errors', () => {
  it('/save reports an error when the save fails', async () => {
    h.saveGeneratedCrew.mockRejectedValueOnce(new Error('nope'));
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    await send('/save');
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('Failed to save crew: nope'),
    );
  });

  it('/save reports a generic error on a non-Error rejection', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    h.saveGeneratedCrew.mockRejectedValueOnce('save-str'); // non-Error -> generic message
    await send('/save');
    expect(h.session.addMessage).toHaveBeenCalledWith('assistant', expect.stringContaining('Failed to save crew'));
  });

  it('/save surfaces a name-conflict message when the crew already exists', async () => {
    const { CrewNameConflictError } = await import('./api/crews');
    h.saveGeneratedCrew.mockRejectedValueOnce(new CrewNameConflictError('Dup Crew'));
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    await send('/save');
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('**Dup Crew** is already in the catalog'),
    );
  });
});

describe('ChatWorkspace — /save overwrite', () => {
  it('/save overwrite replaces an existing crew and confirms with "Updated … in"', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    h.app.loadCatalog.mockClear();
    await send('/save overwrite');
    expect(h.saveGeneratedCrew).toHaveBeenCalledWith(
      expect.anything(), undefined, expect.objectContaining({ overwrite: true }),
    );
    expect(h.app.loadCatalog).toHaveBeenCalled();
    expect(h.session.addMessage).toHaveBeenCalledWith(
      'assistant',
      expect.stringContaining('Updated **Saved Crew** in the catalog'),
    );
  });

  it('/save overwrite <name> forwards the explicit name', async () => {
    render(<ChatWorkspace />);
    startGen();
    await act(async () => { h.genOpts.onComplete('gen-1', { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] }); });
    await send('/save overwrite Renamed Crew');
    expect(h.saveGeneratedCrew).toHaveBeenCalledWith(
      expect.anything(), 'Renamed Crew', expect.objectContaining({ overwrite: true }),
    );
  });
});
