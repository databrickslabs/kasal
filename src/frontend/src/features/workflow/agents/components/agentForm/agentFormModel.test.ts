import { describe, it, expect, vi } from 'vitest';

vi.mock('../../../../../api/memory/DefaultMemoryBackendService', () => ({
  DefaultMemoryBackendService: {
    getInstance: () => ({ getDefaultConfig: () => ({ backend_type: 'default' }) }),
  },
}));

import { buildAgentToSave, initialAgentFormData, selectedToolLabel, uniqueToolIds } from './agentFormModel';

const selections = {
  toolConfigs: {},
  genieSpace: null,
  perplexityConfig: {},
  serperConfig: {},
  mcpServers: [],
};

describe('initialAgentFormData', () => {
  it('gives a new agent the defaults and the default memory backend', () => {
    const data = initialAgentFormData(undefined);
    expect(data).toMatchObject({ name: '', max_iter: 25, max_rpm: 10, memory: true, inject_date: true });
    expect(data.memory_backend_config).toEqual({ backend_type: 'default' });
    expect(data.id).toBeUndefined();
  });

  it('keeps a saved agent\'s id and stringifies its tool ids', () => {
    const data = initialAgentFormData({ id: 'a1', name: 'Writer', tools: [3 as unknown as string], reasoning_effort: 'high' });
    expect(data).toMatchObject({ id: 'a1', name: 'Writer', tools: ['3'], thinking_effort: 'high' });
    expect(data.memory_backend_config).toBeUndefined();
  });
});

describe('buildAgentToSave', () => {
  it('sends cleared overrides as null and drops memory settings when memory is off', () => {
    const formData = { ...initialAgentFormData(undefined), memory: false };
    const saved = buildAgentToSave(formData, selections, []);
    expect(saved).toMatchObject({ max_tokens: null, execution_effort: null, reasoning_effort: null, thinking_budget_tokens: null });
    expect(saved).not.toHaveProperty('embedder_config');
    expect(saved).not.toHaveProperty('memory_backend_config');
    expect(saved).not.toHaveProperty('tool_configs');
  });

  it('writes the selected tools\' configs and the MCP servers', () => {
    const formData = { ...initialAgentFormData(undefined), tools: ['1'] };
    const tools = [{ id: '1', title: 'GenieTool', description: '' }];
    const saved = buildAgentToSave(formData, { ...selections, genieSpace: { id: 's', name: 'S' }, mcpServers: ['m'] }, tools);
    expect(saved.tool_configs).toEqual({ GenieTool: { spaceId: 's', spaceName: 'S' }, MCP_SERVERS: { servers: ['m'] } });
  });

  it('gives an uploaded file source a placeholder fileInfo', () => {
    const formData = {
      ...initialAgentFormData(undefined),
      knowledge_sources: [{ type: 'file', source: 'dir/report.pdf' }, { type: 'url', source: 'https://example.com' }],
    };
    const [file, url] = buildAgentToSave(formData, selections, []).knowledge_sources;
    expect(file.fileInfo).toEqual({ filename: 'report.pdf', path: 'dir/report.pdf', exists: false, is_uploaded: true });
    expect(url).toEqual({ type: 'url', source: 'https://example.com' });
  });
});

describe('tool picker helpers', () => {
  it('dedupes the selection and warns about duplicates', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    expect(uniqueToolIds(['a', 'b', 'b', 'a'])).toEqual(['a', 'b']);
    expect(warn).toHaveBeenCalledWith('Duplicate tool IDs detected:', ['a', 'b']);
    warn.mockRestore();
  });

  it.each([
    [{ id: '1', title: 'GenieTool', description: '' }, '1', 'GenieTool'],
    [undefined, 'DatabricksKnowledgeSearchTool', 'Databricks Knowledge Search Tool'],
    [undefined, '99', '99'],
  ])('labels %j selected as %s', (tool, toolId, expected) => {
    expect(selectedToolLabel(tool, toolId)).toBe(expected);
  });
});
