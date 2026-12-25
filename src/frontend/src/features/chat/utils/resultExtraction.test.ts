/**
 * resultExtraction: reading the chat text and the A2UI surface out of a run's
 * result payload, and stripping an embedded A2UI document from the prose.
 */
import { describe, it, expect } from 'vitest';
import { extractA2uiSurface, extractResultText, stripEmbeddedUiDocument } from './resultExtraction';

const uiDoc = JSON.stringify({
  messages: [
    { createSurface: { surfaceId: 's1', catalogId: 'basic' } },
    {
      updateComponents: {
        surfaceId: 's1',
        components: [
          { id: 'root', component: 'Column', children: ['t'] },
          { id: 't', component: 'Text', variant: 'h1', text: 'Hello' },
        ],
      },
    },
  ],
});

describe('extractResultText', () => {
  it('unwraps the {value: ...} result shape', () => {
    expect(extractResultText({ result: JSON.stringify({ value: 'plain answer' }) })).toBe(
      'plain answer',
    );
    expect(extractResultText({ result: { value: 'obj answer' } })).toBe('obj answer');
  });

  it('end-to-end: the {value: prose+doc} payload renders prose only', () => {
    const payload = JSON.stringify({ value: 'Based on my research, here it is.\n\n```json\n' + uiDoc + '\n```' });
    expect(extractResultText({ result: payload })).toBe('Based on my research, here it is.');
  });

  it('reads the chat text from the composed { text, a2ui } envelope', () => {
    const surface = { surfaceKind: 'presentation', root: 'r', components: [{ id: 'r', component: 'SlideDeck' }], dataModel: {} };
    // As an object…
    expect(extractResultText({ result: { text: 'Here is your deck.', a2ui: surface } })).toBe(
      'Here is your deck.',
    );
    // …and as a JSON string (the other transport shape).
    expect(extractResultText({ result: JSON.stringify({ text: 'Here is your deck.', a2ui: surface }) })).toBe(
      'Here is your deck.',
    );
  });
});

describe('stripEmbeddedUiDocument', () => {
  it('strips a fenced A2UI document but keeps the prose', () => {
    const text = 'Here is your dashboard.\n\n```json\n' + uiDoc + '\n```\n';
    expect(stripEmbeddedUiDocument(text)).toBe('Here is your dashboard.');
  });

  it('strips an unfenced A2UI document', () => {
    const text = 'Delivering the analytics view now.\n\njson\n' + uiDoc + '\n';
    expect(stripEmbeddedUiDocument(text)).toBe('Delivering the analytics view now.');
  });

  it('falls back to a friendly line when only the document was present', () => {
    expect(stripEmbeddedUiDocument(uiDoc)).toBe(
      'Generated an app. View it in the preview pane.',
    );
  });

  it('returns the document\'s own summary line for the chat when present', () => {
    const withSummary = JSON.stringify({
      summary: 'Delivered the Kasal schema overview.',
      messages: [
        { createSurface: { surfaceId: 's1', catalogId: 'basic' } },
        { updateComponents: { components: [{ id: 'root', component: 'Text', text: 'Hello' }] } },
      ],
    });
    expect(stripEmbeddedUiDocument(withSummary)).toBe('Delivered the Kasal schema overview.');
  });

  it('leaves text without UI documents untouched', () => {
    expect(stripEmbeddedUiDocument('just a normal answer { not: ui }')).toBe(
      'just a normal answer { not: ui }',
    );
  });

  it('keeps fenced blocks and bare JSON that only MENTION the UI markers', () => {
    // Fenced json that is not a UI document stays put (and the bare-JSON pass
    // re-checks it without stripping).
    const fencedNonUi = 'Use createSurface like this:\n```json\n{"x": 1}\n```';
    expect(stripEmbeddedUiDocument(fencedNonUi)).toBe(fencedNonUi);
    // Marker mentioned but no opening brace anywhere.
    const noBrace = 'createSurface mentioned without any document';
    expect(stripEmbeddedUiDocument(noBrace)).toBe(noBrace);
  });
});

describe('extractA2uiSurface', () => {
  const surface = {
    surfaceKind: 'dashboard',
    root: 'root',
    components: [{ id: 'root', component: 'Grid', children: [] }],
    dataModel: {},
  };

  it('pulls the surface from a { text, a2ui } object', () => {
    expect(extractA2uiSurface({ result: { text: 'hi', a2ui: surface } })).toEqual(surface);
  });

  it('pulls the surface from a JSON-string result', () => {
    expect(extractA2uiSurface({ result: JSON.stringify({ text: 'hi', a2ui: surface }) })).toEqual(surface);
  });

  it('unwraps a result nested one level (result.result.a2ui)', () => {
    expect(extractA2uiSurface({ result: { result: { text: 'hi', a2ui: surface } } })).toEqual(surface);
  });

  it('returns null for a plain string answer (no rich surface)', () => {
    expect(extractA2uiSurface({ result: 'just a normal answer' })).toBeNull();
  });

  it('returns null for a malformed surface (missing components/surfaceKind)', () => {
    expect(extractA2uiSurface({ result: { text: 'hi', a2ui: { foo: 'bar' } } })).toBeNull();
  });

  it('returns null when there is no result key', () => {
    expect(extractA2uiSurface({})).toBeNull();
  });

  it('returns null (and never throws) for a null result', () => {
    expect(() => extractA2uiSurface({ result: null })).not.toThrow();
    expect(extractA2uiSurface({ result: null })).toBeNull();
  });

  it('returns null (and never throws) when a2ui is not an object', () => {
    expect(() => extractA2uiSurface({ result: { text: 'hi', a2ui: 'nope' } })).not.toThrow();
    expect(extractA2uiSurface({ result: { text: 'hi', a2ui: 'nope' } })).toBeNull();
  });

  it('returns null for a candidate with surfaceKind but no components', () => {
    expect(extractA2uiSurface({ result: { a2ui: { surfaceKind: 'presentation' } } })).toBeNull();
  });
});
