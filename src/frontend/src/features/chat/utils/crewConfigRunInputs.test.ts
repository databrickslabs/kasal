/**
 * What a chat run adds to a saved crew's first task: the answer it works from,
 * the conversation it continues and the inputs its tasks never mention.
 */
import { describe, it, expect } from 'vitest';
import {
  MACHINERY_INPUTS,
  attachConversation,
  attachReferencedAnswer,
  attachRunInputs,
  attachUnreferencedInputs,
} from './crewConfigRunInputs';
import type { YamlEntries } from './crewConfigShared';

const twoTasks = (): YamlEntries => ({
  task_1: { description: '  First task.  ' },
  task_2: { description: 'Second task.' },
});

describe('attachReferencedAnswer', () => {
  it('puts the referenced answer under the FIRST task only, as source material', () => {
    const tasks = twoTasks();
    attachReferencedAnswer(tasks, { referenced_answer: '  The summary on screen.  ' });
    expect(tasks.task_1.description).toBe(
      'First task.\n\nWork from the following, which the user is referring to. It is the ' +
        'material for this run — do not go and gather it again:\n\nThe summary on screen.',
    );
    expect(tasks.task_2.description).toBe('Second task.');
  });

  it('does nothing without a referenced answer, or without tasks', () => {
    const tasks = twoTasks();
    attachReferencedAnswer(tasks, { referenced_answer: '   ' });
    attachReferencedAnswer(tasks);
    expect(tasks.task_1.description).toBe('  First task.  ');
    const empty: YamlEntries = {};
    attachReferencedAnswer(empty, { referenced_answer: 'x' });
    expect(empty).toEqual({});
  });

  it('treats a missing description as empty', () => {
    const tasks: YamlEntries = { task_1: {} };
    attachReferencedAnswer(tasks, { referenced_answer: 'doc' });
    expect(String(tasks.task_1.description).startsWith('\n\nWork from the following')).toBe(true);
  });
});

describe('attachConversation', () => {
  it('adds the transcript as context, and skips a blank one', () => {
    const tasks = twoTasks();
    attachConversation(tasks, { conversation: ' ' });
    expect(tasks.task_1.description).toBe('  First task.  ');
    attachConversation(tasks, { conversation: 'user: hi' });
    expect(tasks.task_1.description).toContain('This run continues a conversation.');
    expect(tasks.task_1.description).toMatch(/\n\nuser: hi$/);
  });
});

describe('attachUnreferencedInputs', () => {
  it('appends only declared inputs no placeholder mentions', () => {
    const tasks: YamlEntries = { task_1: { description: 'About {region}.' } };
    attachUnreferencedInputs(tasks, { region: 'DACH', topic: 'AI', blank: ' ', user_request: 'q' });
    expect(tasks.task_1.description).toBe(
      'About {region}.\n\nInputs for this run — use them, and prefer them over anything ' +
        'recalled from memory:\n- topic: AI',
    );
  });

  it('leaves the task alone when every input is referenced, machinery, or there are none', () => {
    const tasks: YamlEntries = { task_1: { description: 'About {region}.' } };
    attachUnreferencedInputs(tasks, { region: 'DACH', prompt: 'p', run_name: 'r' });
    attachUnreferencedInputs(tasks);
    expect(tasks.task_1.description).toBe('About {region}.');
  });

  it('skips an input whose value is missing', () => {
    const tasks: YamlEntries = { task_1: { description: 'Go.' } };
    attachUnreferencedInputs(tasks, { region: null as unknown as string });
    expect(tasks.task_1.description).toBe('Go.');
  });

  it('never echoes the run machinery', () => {
    expect([...MACHINERY_INPUTS]).toEqual([
      'user_request', 'prompt', 'run_name', 'referenced_answer', 'conversation',
    ]);
  });
});

describe('attachRunInputs', () => {
  it('adds source, conversation and inputs in that order', () => {
    const tasks: YamlEntries = { task_1: { description: 'Go.' } };
    attachRunInputs(tasks, { referenced_answer: 'SRC', conversation: 'CONV', topic: 'T' });
    const text = String(tasks.task_1.description);
    expect(text.indexOf('SRC')).toBeLessThan(text.indexOf('CONV'));
    expect(text.indexOf('CONV')).toBeLessThan(text.indexOf('- topic: T'));
  });
});
