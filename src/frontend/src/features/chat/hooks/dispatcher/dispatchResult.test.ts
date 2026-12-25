import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { DispatchResult, IntentType } from '../../types/dispatcher';
import { useExecutionStore } from '../../store/executionStore';
import {
  crewToGenerationData,
  describeGeneratedCrew,
  effectiveIntent,
  getAssistantResponse,
  getResultType,
} from './dispatchResult';
import { runDispatchFollowUps, type FollowUpContext } from './dispatchFollowUps';
import type { UseDispatcherOptions } from './types';

const result = (intent: string, generation_result: unknown): DispatchResult => ({
  dispatcher: { intent: intent as IntentType, confidence: 1, extracted_info: {} },
  generation_result,
  service_called: null,
});

describe('dispatchResult — routed ("Use existing") results', () => {
  it('resolves catalog_route to the execute_* it carries, else catalog_no_match', () => {
    expect(effectiveIntent(result('catalog_route', { type: 'execute_flow' }))).toBe('execute_flow');
    expect(effectiveIntent(result('catalog_route', { type: 'execute_crew' }))).toBe('execute_crew');
    expect(effectiveIntent(result('catalog_route', null))).toBe('catalog_no_match');
  });

  it('a routed miss answers with its own message and the no-match result type', () => {
    const miss = result('catalog_route', { type: 'catalog_no_match', message: 'Nothing published matches.' });
    expect(getAssistantResponse(miss)).toBe('Nothing published matches.');
    expect(getResultType(miss)).toBe('catalog_no_match');
    expect(getAssistantResponse(result('catalog_route', null))).toBe('');
    expect(getResultType(result('catalog_route', null))).toBeUndefined();
  });

  it('a routed run reads exactly like the execute_* it resolved to', () => {
    const routed = result('catalog_route', { type: 'execute_crew', message: 'Running Sales crew.' });
    expect(getAssistantResponse(routed)).toBe('Running Sales crew.');
    expect(getResultType(routed)).toBe('execute_crew');
  });
});

describe('dispatchResult — lookup tables', () => {
  it('an intent named like an Object.prototype member gets the generic answer, not a prototype hit', () => {
    const odd = result('toString', { message: 42 });
    expect(getAssistantResponse(odd)).toBe('Your request has been processed.');
    expect(getResultType(odd)).toBeUndefined();
  });

  it('describes a generated crew agents first, then numbered tasks', () => {
    const data = crewToGenerationData({
      agents: [{ name: 'Ana', role: 'Analyst' }, { role: 'Writer' }],
      tasks: [{ description: 'Summarise the quarter' }],
    });
    expect(describeGeneratedCrew(data)).toBe(
      'Crew generation complete!\n\n1. **Ana** (Analyst)\n2. **Writer**\n3. Task: **Task 1**: Summarise the quarter\n',
    );
  });
});

describe('dispatchFollowUps', () => {
  const ctx = (overrides: Partial<UseDispatcherOptions> = {}, resultType?: string): FollowUpContext => ({
    options: {
      saveUserMessage: vi.fn(async () => 'user-msg-id'),
      addMessage: vi.fn(() => 'msg-id'),
      addMessageToTargetSession: vi.fn(() => 'msg-id'),
      updateMessage: vi.fn(),
      updateMessageInTargetSession: vi.fn(),
      onStartGenerationStream: vi.fn(),
      onStartExecutionStream: vi.fn(),
      onExecuteCrew: vi.fn(),
      getCurrentSessionId: vi.fn(() => 'session-1'),
      ensureSession: vi.fn(async () => 'session-1'),
      ...overrides,
    },
    originSessionId: 'session-1',
    resultType,
  });

  beforeEach(() => {
    vi.useFakeTimers();
    useExecutionStore.getState().setHeldConversation(null);
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it('a routed conversational crew holds the chat and starts with its routed fields', () => {
    const context = ctx();
    runDispatchFollowUps(
      result('catalog_route', {
        type: 'execute_crew',
        plan: { id: 'p1', name: 'Plan', nodes: [], edges: [] },
        capability: 'sales_chat',
        conversational: true,
        request: 'how are sales',
      }),
      context,
    );
    expect(useExecutionStore.getState().heldConversation).toBe('sales_chat');
    expect(context.options.onExecuteCrew).not.toHaveBeenCalled();
    vi.advanceTimersByTime(300);
    expect(context.options.onExecuteCrew).toHaveBeenCalledWith(
      { id: 'p1', name: 'Plan', nodes: [], edges: [] },
      expect.objectContaining({ capability: 'sales_chat', request: 'how are sales' }),
    );
  });

  it('a catalog_load answered with a list of matches pends nothing', () => {
    const onCrewLoaded = vi.fn();
    runDispatchFollowUps(
      result('catalog_load', { type: 'catalog_list', plans: [], plan: { id: 'p1' } }),
      ctx({ onCrewLoaded }, 'catalog_list'),
    );
    expect(onCrewLoaded).not.toHaveBeenCalled();
  });
});
