import { describe, expect, it } from 'vitest';
import AccountTreeIcon from '@mui/icons-material/AccountTree';
import GroupIcon from '@mui/icons-material/Group';
import { extractResultText, normalizeResultMarkdown, parseTraceJson } from './resultText';
import {
  avatarColor,
  catalogSavesFlow,
  formatIntentLabel,
  intentColor,
  intentIcon,
  offersCatalogAction,
  offersRunActions,
} from './messageAppearance';
import { generationResultOf } from './generationResult';
import type { ChatMessage } from '../../types/index';

const msg = (overrides: Partial<ChatMessage>): ChatMessage => ({
  id: 'm', type: 'assistant', content: '', timestamp: new Date(0), ...overrides,
});

describe('extractResultText', () => {
  it('reads the envelope text, then the legacy value, then one wrapper level', () => {
    expect(extractResultText('{"text":"a","value":"b"}')).toBe('a');
    expect(extractResultText('{"text":"  ","value":"b"}')).toBe('b');
    expect(extractResultText('{"result":{"text":"wrapped"}}')).toBe('wrapped');
    expect(extractResultText('{"output":"{\\"text\\":\\"nested\\"}"}')).toBe('nested');
    expect(extractResultText('{"output":"plain answer"}')).toBe('plain answer');
  });

  it('a blank non-JSON wrapper ends the search with no answer', () => {
    expect(extractResultText('{"result":"","output":"later"}')).toBe('');
  });

  it('a JSON wrapper without an answer keeps looking', () => {
    expect(extractResultText('{"result":"{\\"a\\":1}","output":"later"}')).toBe('later');
  });

  it('is null for anything that is not a JSON object', () => {
    expect(extractResultText('plain')).toBeNull();
    expect(extractResultText('[1]')).toBeNull();
    expect(extractResultText('{bad')).toBeNull();
  });
});

describe('parseTraceJson', () => {
  it('unwraps a json fence, and tells null apart from not-JSON', () => {
    expect(parseTraceJson('```json\n{"a": 1}\n```')).toEqual({ value: { a: 1 } });
    expect(parseTraceJson('null')).toEqual({ value: null });
    expect(parseTraceJson('not json')).toBeNull();
  });
});

describe('normalizeResultMarkdown', () => {
  it('spaces headers and list ends with one blank line; blank runs before a list collapse to none', () => {
    expect(normalizeResultMarkdown('# Title\nintro\n\n\n- a\n- b\nafter')).toBe('# Title\n\nintro\n- a\n- b\n\nafter');
  });
});

describe('message appearance', () => {
  it('maps intents to icons and colours, with a fallback for unknown ones', () => {
    expect(intentIcon('generate_crew')).toBe(GroupIcon);
    expect(intentIcon('constructor')).toBe(AccountTreeIcon);
    expect(intentColor('generate_crew')).toBe('success');
    expect(intentColor('toString')).toBe('default');
    expect(formatIntentLabel('generate_crew')).toBe('Generate Crew');
  });

  it('colours avatars by message type', () => {
    expect(avatarColor('user')).toBe('primary.main');
    expect(avatarColor('trace')).toBe('warning.main');
    expect(avatarColor('result')).toBe('success.main');
    expect(avatarColor('assistant')).toBe('secondary.main');
  });

  it('offers the catalog action on a finished generation only', () => {
    expect(offersCatalogAction(msg({ content: '✓ Crew generated successfully' }))).toBe(true);
    expect(offersCatalogAction(msg({ content: '✓ Crew generated successfully', isIntermediate: true }))).toBe(false);
    expect(offersCatalogAction(msg({ type: 'result', metadata: { catalogKind: 'crew' } }))).toBe(false);
    expect(catalogSavesFlow(msg({ content: 'Your flow is on the canvas.' }))).toBe(true);
    expect(catalogSavesFlow(msg({ metadata: { catalogKind: 'crew' } }))).toBe(false);
  });

  it('offers run actions on finished run output', () => {
    expect(offersRunActions(msg({ type: 'execution' }))).toBe(true);
    expect(offersRunActions(msg({ type: 'result', isIntermediate: true }))).toBe(false);
    expect(offersRunActions(msg({ type: 'trace' }))).toBe(false);
  });
});

describe('generationResultOf', () => {
  it('reads the generated item for the message intent', () => {
    expect(generationResultOf(msg({ intent: 'generate_agent', result: { agent: { name: 'A', role: 'R' } } })))
      .toEqual({ kind: 'agent', agent: { name: 'A', role: 'R' } });
    expect(generationResultOf(msg({ intent: 'generate_task', result: { agent: { name: 'A' } } }))).toBeNull();
    expect(generationResultOf(msg({ intent: 'hasOwnProperty', result: { crew: {} } }))).toBeNull();
    expect(generationResultOf(msg({ type: 'result', intent: 'generate_crew', result: { crew: {} } }))).toBeNull();
  });
});
