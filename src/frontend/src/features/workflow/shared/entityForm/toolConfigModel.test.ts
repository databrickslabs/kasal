import { describe, it, expect } from 'vitest';
import {
  genieSpaceFromToolConfigs,
  hasSelectedTool,
  matchesToolIdOrTitle,
  mcpServerList,
  mcpServersFromToolConfigs,
  withGenieToolConfig,
  withMcpServersConfig,
  withObjectToolConfig,
} from './toolConfigModel';

const tools = [
  { id: 1, title: 'GenieTool', description: '' },
  { id: '2', title: 'PerplexityTool', description: '' },
];

describe('hasSelectedTool', () => {
  it('matches by id alone by default', () => {
    expect(hasSelectedTool(['1'], tools, 'GenieTool')).toBe(true);
    expect(hasSelectedTool(['GenieTool'], tools, 'GenieTool')).toBe(false);
  });

  it('also matches a title used as the id with the task rule', () => {
    expect(hasSelectedTool(['GenieTool'], tools, 'GenieTool', matchesToolIdOrTitle)).toBe(true);
    expect(hasSelectedTool([2], tools, 'PerplexityTool', matchesToolIdOrTitle)).toBe(true);
  });
});

describe('reading saved tool configs', () => {
  it.each([
    [{ GenieTool: { spaceId: 's1', spaceName: 'Sales' } }, { id: 's1', name: 'Sales' }],
    [{ GenieTool: { space_id: 's2' } }, { id: 's2', name: 's2' }],
    [{ GenieTool: { spaceId: 42 } }, null],
    [{}, null],
  ])('reads the Genie space from %j', (configs, expected) => {
    expect(genieSpaceFromToolConfigs(configs)).toEqual(expected);
  });

  it.each([
    [{ MCP_SERVERS: { servers: ['a'] } }, ['a']],
    [{ MCP_SERVERS: ['b'] }, ['b']],
    [{ MCP_SERVERS: { servers: 'c' } }, []],
    [{}, null],
  ])('reads the MCP servers from %j', (configs, expected) => {
    expect(mcpServersFromToolConfigs(configs)).toEqual(expected);
  });

  it.each([
    [['a', 'b'], ['a', 'b']],
    ['a', ['a']],
    [null, []],
  ])('lists the MCP selection %j', (value, expected) => {
    expect(mcpServerList(value)).toEqual(expected);
  });
});

describe('rebuilding tool configs on save', () => {
  it('writes the Genie space only while the tool is selected, and drops it without a space', () => {
    const space = { id: 's1', name: 'Sales' };
    expect(withGenieToolConfig({}, space, true)).toEqual({ GenieTool: { spaceId: 's1', spaceName: 'Sales' } });
    expect(withGenieToolConfig({ GenieTool: 'old' }, space, false)).toEqual({ GenieTool: 'old' });
    expect(withGenieToolConfig({ GenieTool: 'old' }, null, true)).toEqual({});
  });

  it('keeps a non-empty object config of a selected tool and drops it once unselected', () => {
    expect(withObjectToolConfig({}, 'PerplexityTool', { model: 'x' }, true)).toEqual({ PerplexityTool: { model: 'x' } });
    expect(withObjectToolConfig({ PerplexityTool: { a: 1 } }, 'PerplexityTool', {}, true)).toEqual({ PerplexityTool: { a: 1 } });
    expect(withObjectToolConfig({ PerplexityTool: { a: 1 } }, 'PerplexityTool', { a: 1 }, false)).toEqual({});
  });

  it('writes MCP servers in the dict shape, or drops them when none are selected', () => {
    expect(withMcpServersConfig({}, ['a'])).toEqual({ MCP_SERVERS: { servers: ['a'] } });
    expect(withMcpServersConfig({ MCP_SERVERS: ['a'] }, [])).toEqual({});
  });
});
