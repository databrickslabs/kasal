import { describe, expect, it } from 'vitest';
import {
  buildRunInputs,
  convertExecutionItemToRun,
  extractYamlSources,
  httpStatusOf,
  stringifyYamlData,
  toYamlObject,
} from './runConversion';

const agents = { researcher: { role: 'R' } };
const tasks = { write: { description: 'W' } };

describe('extractYamlSources', () => {
  it('reads the YAML from object inputs, JSON-string inputs, the row, or another JSON column', () => {
    expect(extractYamlSources({ inputs: { agents_yaml: agents, tasks_yaml: tasks } })).toEqual({ agents, tasks });
    expect(extractYamlSources({ inputs: JSON.stringify({ agents_yaml: agents, tasks_yaml: tasks }) })).toEqual({ agents, tasks });
    expect(extractYamlSources({ inputs: 'not json', agents_yaml: 'a: 1', tasks_yaml: tasks })).toEqual({ agents: 'a: 1', tasks });
    expect(extractYamlSources({ blob: JSON.stringify({ agents_yaml: agents, tasks_yaml: tasks }) })).toEqual({ agents, tasks });
  });

  it('fills a missing half from a later source and ignores falsy values', () => {
    expect(extractYamlSources({ inputs: { agents_yaml: agents, tasks_yaml: '' }, tasks_yaml: tasks })).toEqual({ agents, tasks });
    expect(extractYamlSources({
      a: JSON.stringify({ agents_yaml: 'first', tasks_yaml: 0 }),
      b: JSON.stringify({ agents_yaml: 'second', tasks_yaml: 'later' }),
      c: 'agents_yaml tasks_yaml but not json',
    })).toEqual({ agents: 'first', tasks: 'later' });
    expect(extractYamlSources({ inputs: 'null' })).toEqual({ agents: null, tasks: null });
  });
});

describe('YAML forms', () => {
  it('stringifies objects, keeps non-blank strings, and blanks the rest', () => {
    expect(stringifyYamlData(agents)).toBe(JSON.stringify(agents));
    expect(stringifyYamlData('  ')).toBe('');
    expect(stringifyYamlData('a: 1')).toBe('a: 1');
    expect(stringifyYamlData(7)).toBe('7');
    expect(stringifyYamlData(null)).toBe('');
  });

  it('turns the YAML into an object only when it is one or parses to one', () => {
    expect(toYamlObject(agents)).toBe(agents);
    expect(toYamlObject(JSON.stringify(agents))).toEqual(agents);
    expect(toYamlObject('a: 1')).toEqual({});
    expect(toYamlObject('"text"')).toEqual({});
    expect(toYamlObject(5)).toEqual({});
  });
});

describe('buildRunInputs', () => {
  it('lays the YAML over the row inputs, or uses the YAML alone, or nothing', () => {
    expect(buildRunInputs({ model: 'm' }, agents, tasks)).toEqual({ model: 'm', agents_yaml: agents, tasks_yaml: tasks });
    expect(buildRunInputs('{"model":"m"}', {}, {})).toEqual({ model: 'm', agents_yaml: {}, tasks_yaml: {} });
    expect(buildRunInputs('[1]', {}, {})).toEqual({ agents_yaml: {}, tasks_yaml: {} });
    expect(buildRunInputs('bad', {}, {})).toEqual({ agents_yaml: {}, tasks_yaml: {} });
    expect(buildRunInputs(undefined, agents, {})).toEqual({ agents_yaml: agents, tasks_yaml: {} });
    expect(buildRunInputs(undefined, {}, {})).toBeUndefined();
    expect(buildRunInputs(42, {}, {})).toBeUndefined();
  });
});

describe('convertExecutionItemToRun', () => {
  it('maps a full detail row', () => {
    const run = convertExecutionItemToRun({
      id: 3, job_id: 'job-1', status: 'completed', run_name: 'Nightly', crew_id: 'crew-1', model: undefined,
      inputs: { agents_yaml: agents, tasks_yaml: tasks, model: 'from-inputs', execution_type: 'flow', flow_id: 'f1' },
      result: { out: 1 }, group_id: 'g',
    });
    expect(run).toMatchObject({
      id: '3', job_id: 'job-1', status: 'COMPLETED', run_name: 'Nightly', crew_id: 'crew-1', model: 'from-inputs',
      execution_type: 'flow', flow_id: 'f1', agents_yaml: JSON.stringify(agents), tasks_yaml: JSON.stringify(tasks),
      result: { out: 1 }, group_id: 'g',
    });
  });

  it('fills the defaults a sparse list row needs', () => {
    const run = convertExecutionItemToRun({ execution_id: 'exec-9', result: null, crew_id: 5, execution_type: '' });
    expect(run).toMatchObject({ id: 'exec-9', job_id: 'exec-9', status: 'UNKNOWN', run_name: 'Run exec-9', agents_yaml: '', tasks_yaml: '' });
    expect(run.result).toBeUndefined();
    expect(run.inputs).toBeUndefined();
    expect(run.crew_id).toBeUndefined();
    expect(run.execution_type).toBe('');
  });
});

describe('httpStatusOf', () => {
  it('reads the status of a response-carrying error only', () => {
    expect(httpStatusOf({ response: { status: 404 } })).toBe(404);
    expect(httpStatusOf({ response: 'text' })).toBeUndefined();
    expect(httpStatusOf({ response: {} })).toBeUndefined();
    expect(httpStatusOf(new Error('x'))).toBeUndefined();
    expect(httpStatusOf(null)).toBeUndefined();
  });
});
