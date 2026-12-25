/**
 * A one-slide edit from the chat (`/refine` on the latest deck).
 *
 * The edit shows as one live activity step in the session that asked. When the
 * run id arrives the step is updated to carry it; that update used to rewrite
 * the step's sublabel to the raw instruction, dropping the clipping and the
 * model the step was posted with, so a long instruction suddenly overflowed
 * the step and the model vanished mid-run.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';

const h = vi.hoisted(() => {
  const session = {
    currentSessionId: 'A' as string | null,
    messages: [] as unknown[],
    addMessage: vi.fn((..._a: unknown[]) => 'step-local'),
    addMessageToTargetSession: vi.fn((..._a: unknown[]) => 'step-1'),
    updateMessage: vi.fn(),
    updateMessageInTargetSession: vi.fn(),
  };
  return { session, useSessionStore: { getState: () => session }, refineSlide: vi.fn() };
});

vi.mock('../../../../app/sessions/sessionStore', () => ({ useSessionStore: h.useSessionStore }));
vi.mock('../../../../api/chat/DeckService', () => ({ DeckService: { refineSlide: h.refineSlide } }));

import { clipInstruction, runSlideCall, slideEditError, type SlideCallPlan } from './slideEdit';
import { useExecutionStore } from '../../store/executionStore';

const plan: SlideCallPlan = {
  kind: 'call',
  request: { mode: 'refine', instruction: 'bigger chart', slide: '<section>1</section>' },
  apply: (section: string) => `<section>${section}</section>`,
  focus: 0,
  summary: 'Editing slide 1',
  done: 'Edited slide 1',
};

const LONG = 'make the chart on this slide much bigger and move the legend under it, then recolour every bar';

beforeEach(() => {
  vi.clearAllMocks();
  h.session.currentSessionId = 'A';
});

describe('a one-slide edit', () => {
  it('keeps the clipped instruction and model on the step when the run id arrives', async () => {
    h.refineSlide.mockImplementation(async (_req: unknown, onStarted: (id: string) => void) => {
      onStarted('job-7');
      return { section: 'new', model: 'served-model', job_id: 'job-7' };
    });

    await runSlideCall(plan, LONG, 'claude-sonnet');

    const posted = h.session.addMessageToTargetSession.mock.calls[0];
    const postedStep = (posted[3] as { resultData: { sublabel: string } }).resultData;
    expect(postedStep.sublabel).toBe(`${clipInstruction(LONG)} · claude-sonnet`);

    const [owner, stepId, started] = h.session.updateMessageInTargetSession.mock.calls[0];
    expect([owner, stepId]).toEqual(['A', 'step-1']);
    expect(started).toEqual(expect.objectContaining({
      executionId: 'job-7',
      resultData: expect.objectContaining({ kind: 'tool_call', sublabel: postedStep.sublabel }),
    }));
  });

  it('posts the spliced deck to the session that asked and marks the step done', async () => {
    h.refineSlide.mockResolvedValue({ section: 'new', model: 'served-model', job_id: 'job-7' });

    await runSlideCall(plan, 'bigger chart', 'claude-sonnet');

    expect(h.refineSlide).toHaveBeenCalledWith(
      expect.objectContaining({ instruction: 'bigger chart', model: 'claude-sonnet' }), expect.any(Function));
    const done = h.session.updateMessageInTargetSession.mock.calls.at(-1);
    expect(done?.[2]).toEqual(expect.objectContaining({
      executionId: 'job-7',
      resultData: expect.objectContaining({ kind: 'tool_result', label: 'Edited slide 1', sublabel: 'served-model · Agent run' }),
    }));
    const deck = h.session.addMessageToTargetSession.mock.calls.at(-1);
    expect(deck?.[0]).toBe('A');
    expect(String(deck?.[2])).toContain('<section>new</section>');
    expect(h.session.addMessage).not.toHaveBeenCalled();
    expect(useExecutionStore.getState().isGenerating).toBe(false);
  });

  it('sends no model for Auto and reports the API detail when the edit fails', async () => {
    h.refineSlide.mockRejectedValue({ response: { data: { detail: 'quota exceeded' } } });

    await runSlideCall(plan, 'bigger chart', 'auto');

    expect(h.refineSlide).toHaveBeenCalledWith(expect.objectContaining({ model: null }), expect.any(Function));
    const failed = h.session.updateMessageInTargetSession.mock.calls.at(-1);
    expect(failed?.[2]).toEqual(expect.objectContaining({
      resultData: expect.objectContaining({ kind: 'event', detail: 'quota exceeded' }),
    }));
    expect(h.session.addMessageToTargetSession).toHaveBeenLastCalledWith(
      'A', 'assistant', 'Could not editing slide 1: quota exceeded', undefined);
  });

  it('posts to the open chat when there is no session yet', async () => {
    h.session.currentSessionId = null;
    h.refineSlide.mockResolvedValue({ section: null, error: 'no slide' });

    await runSlideCall(plan, 'bigger chart', undefined);

    expect(h.session.addMessageToTargetSession).not.toHaveBeenCalled();
    expect(h.session.updateMessage).toHaveBeenCalledWith('step-local', expect.objectContaining({ resultType: 'trace' }));
    expect(h.session.addMessage).toHaveBeenLastCalledWith('assistant', 'Could not editing slide 1: no slide', undefined);
  });
});

describe('slideEditError', () => {
  it('prefers the API detail, then the error message, then a generic reason', () => {
    expect(slideEditError({ response: { data: { detail: 'bad slide' } } })).toBe('bad slide');
    expect(slideEditError(new Error('boom'))).toBe('boom');
    expect(slideEditError('weird')).toBe('The edit failed');
  });
});
