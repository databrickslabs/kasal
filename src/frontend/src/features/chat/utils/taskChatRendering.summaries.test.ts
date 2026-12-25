/**
 * summarizeTaskOutput / cleanTaskLabel: the chat line and activity label a
 * finished task is shown with. More cases: taskChatRendering.test.ts.
 */
import { describe, it, expect } from 'vitest';
import { cleanTaskLabel, summarizeTaskOutput } from './taskChatRendering';

describe('summarizeTaskOutput — chat summary line', () => {
  it('returns null for empty', () => {
    expect(summarizeTaskOutput('   ', null)).toBeNull();
  });
  it('returns null for short status noise', () => {
    expect(summarizeTaskOutput('Calling tools now', null)).toBeNull();
    expect(summarizeTaskOutput('Thinking...', null)).toBeNull();
  });
  it('describes a preview when present (always an app — A2UI is the only preview kind)', () => {
    expect(summarizeTaskOutput('x', { type: 'ui', data: 'd' })).toBe(
      'Generated an app. View it in the preview pane.',
    );
  });
  it('truncates plain text long enough to bury the conversation', () => {
    // 500 characters used to trip this; a step output that short is now shown
    // in full, because a step is posted so it can be read. See PREVIEW_TRIGGER
    // in taskChatRendering.
    const long = 'z'.repeat(20000);
    expect(summarizeTaskOutput(long, null)?.endsWith('…')).toBe(true);
  });
  it('returns normal short text unchanged', () => {
    expect(summarizeTaskOutput('a normal result', null)).toBe('a normal result');
  });
  it('never dumps raw A2UI JSON into the chat, even when no preview was extracted', () => {
    const uiJson = JSON.stringify({
      messages: [{ updateComponents: { components: [{ id: 'root', component: 'Text', text: 'hi' }] } }],
    });
    const out = summarizeTaskOutput(uiJson, null);
    expect(out).not.toBeNull();
    expect(out).not.toContain('createSurface');
    expect(out).not.toContain('updateComponents');
  });
  it('uses the model-authored summary as the chat line when present', () => {
    const uiJson = JSON.stringify({
      summary: 'Built a 3-section discovery plan.',
      messages: [{ updateComponents: { components: [{ id: 'root', component: 'Text', text: 'x' }] } }],
    });
    expect(summarizeTaskOutput(uiJson, { type: 'ui', data: uiJson })).toBe(
      'Built a 3-section discovery plan.',
    );
  });
});

describe('cleanTaskLabel — activity label', () => {
  it('falls back to "Task" for empty input', () => {
    expect(cleanTaskLabel('')).toBe('Task');
    expect(cleanTaskLabel('   ')).toBe('Task');
  });
  it('collapses the refine prompt to a clean label instead of dumping the artifact', () => {
    const refinePrompt =
      'Improve the artifact below based on this instruction.\n\nINSTRUCTION:\n' +
      'remove this from the title Executive Dashboard\n\nCURRENT ARTIFACT:\n<!DOCTYPE html><html>...';
    expect(cleanTaskLabel(refinePrompt)).toBe('Refined artifact');
  });
  it('keeps a short single-line task name as-is', () => {
    expect(cleanTaskLabel('Gather Latest Swiss News')).toBe('Gather Latest Swiss News');
  });
  it('uses the first line and truncates an over-long description', () => {
    const long = 'Research and compile the most recent data '.repeat(5);
    const label = cleanTaskLabel(`${long}\nsecond line`);
    expect(label.endsWith('…')).toBe(true);
    expect(label).not.toContain('second line');
    expect(label.length).toBeLessThanOrEqual(81);
  });
});
