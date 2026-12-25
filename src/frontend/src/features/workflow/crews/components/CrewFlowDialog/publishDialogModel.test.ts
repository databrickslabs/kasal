import { describe, expect, it } from 'vitest';
import type { PublicationResponse } from '../../../../../types/workflow/publication';
import {
  DEFAULT_PROTOCOLS,
  externalNameHelp,
  flowCrewNames,
  formFromPublication,
  publishErrorMessage,
  toExternalName,
} from './publishDialogModel';
import { deriveCrewInputFields } from './publicationInputFields';

describe('formFromPublication', () => {
  it('seeds a new publication from the entity name, all destinations and the derived fields', () => {
    expect(formFromPublication(null, 'crew', 'Sales Report!', [])).toEqual({
      externalName: 'sales_report',
      description: '',
      protocols: DEFAULT_PROTOCOLS,
      conversational: false,
      inputFields: deriveCrewInputFields([]),
    });
  });

  it('keeps the saved name, so editing does not rename what clients pinned', () => {
    const saved = {
      external_name: 'pinned_name', description: 'Weekly numbers', protocols: ['mcp'], conversational: true,
    } as unknown as PublicationResponse;

    expect(formFromPublication(saved, 'crew', 'Renamed Crew', [])).toMatchObject({
      externalName: 'pinned_name', description: 'Weekly numbers', protocols: ['mcp'], conversational: true,
    });
  });
});

describe('toExternalName', () => {
  it('lowercases, joins words with underscores and never starts with a digit', () => {
    expect(toExternalName('  9 Lives -- Report ')).toBe('x9_lives_report');
  });
});

describe('externalNameHelp', () => {
  it('explains the rule only when a typed name breaks it', () => {
    expect(externalNameHelp('Bad Name', false, false)).toMatch(/lowercase letters/);
    expect(externalNameHelp('', false, false)).toBe('The identifier connected clients use to run this workload.');
    expect(externalNameHelp('ok', true, true)).toBe('Changing this name affects clients using the current name.');
  });
});

describe('publishErrorMessage', () => {
  it('prefers the server detail, then the error message, then a generic line', () => {
    expect(publishErrorMessage({ response: { data: { detail: 'Name already taken' } } })).toBe('Name already taken');
    expect(publishErrorMessage(new Error('Network down'))).toBe('Network down');
    expect(publishErrorMessage('nope')).toBe('Could not publish');
  });
});

describe('flowCrewNames', () => {
  it('lists each crew on a flow canvas once, by crew name or label', () => {
    const nodes = [
      { type: 'crewNode', data: { crewName: 'Research' } },
      { type: 'crewNode', data: { label: 'Research' } },
      { type: 'crewNode', data: { label: 'Writing' } },
      { type: 'agentNode', data: { label: 'Not a crew' } },
      { type: 'crewNode', data: {} },
    ];

    expect(flowCrewNames(nodes)).toEqual(['Research', 'Writing']);
  });
});
