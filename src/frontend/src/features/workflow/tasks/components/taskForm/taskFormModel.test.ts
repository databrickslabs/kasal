import { describe, it, expect, vi } from 'vitest';
import type { Task } from '../../../../../api/workflow/TaskService';
import {
  advancedConfigFor,
  applyAdvancedConfigChange,
  buildTaskToolConfigs,
  cleanTaskForSave,
  initialTaskFormData,
  taskSaveValidationError,
  withGuardrailField,
} from './taskFormModel';

const selectedOnly = (...titles: string[]) => (title: string) => titles.includes(title);

const task = (overrides: Partial<Task> = {}): Task => ({ ...initialTaskFormData(), name: 'Report', ...overrides });

describe('initialTaskFormData', () => {
  it('gives a new task the default config', () => {
    expect(initialTaskFormData().config).toMatchObject({ cache_ttl: 3600, max_retries: 3, error_handling: 'default', markdown: false });
  });

  it('fills a saved config\'s gaps and reads a string markdown flag', () => {
    const saved = { ...task(), markdown: 'true' as unknown as boolean, config: { condition: 'is_data_missing' } as Task['config'] };
    const data = initialTaskFormData(saved);
    expect(data.markdown).toBe(true);
    expect(data.config).toMatchObject({ condition: 'is_data_missing', retry_on_fail: true, llm_guardrail: null });
  });
});

describe('taskSaveValidationError', () => {
  it.each([
    [task({ name: ' ' }), selectedOnly(), 'Task name is required'],
    [task(), selectedOnly('GenieTool'), 'Please select a Genie Space when GenieTool is selected'],
    [task(), selectedOnly('AgentBricksTool'), 'Please select an AgentBricks Endpoint when AgentBricksTool is selected'],
    [task(), selectedOnly('GenieTool', 'AgentBricksTool'), 'Please select a Genie Space when GenieTool is selected'],
    [task(), selectedOnly(), null],
  ])('checks %#', (formData, isSelected, expected) => {
    expect(taskSaveValidationError(formData, isSelected, null, null)).toBe(expected);
  });
});

describe('saving a task', () => {
  it('keeps selected tools\' configs and drops unselected ones', () => {
    const configs = buildTaskToolConfigs({
      toolConfigs: { PerplexityTool: { model: 'x' }, SerperDevTool: { n: 1 }, 'Remote Agent': { remotes: [] } },
      genieSpace: null,
      agentBricksEndpoint: { id: 'ep', name: 'Endpoint' },
      mcpServers: [],
    }, selectedOnly('PerplexityTool', 'AgentBricksTool'));
    expect(configs).toEqual({
      PerplexityTool: { model: 'x' },
      'Remote Agent': { remotes: [] },
      AgentBricksTool: { endpointName: 'Endpoint' },
    });
  });

  it('syncs markdown and the LLM guardrail between the task and its config', () => {
    const guardrail = { description: 'Check it' };
    const formData = task({ markdown: false, config: { ...task().config, markdown: true, llm_guardrail: guardrail, condition: 'other' } });
    const cleaned = cleanTaskForSave(formData, {});
    expect(cleaned).toMatchObject({ markdown: true, llm_guardrail: guardrail, tool_configs: {} });
    expect(cleaned.config).toMatchObject({ markdown: true, llm_guardrail: guardrail, condition: undefined });
  });
});

describe('editing a task', () => {
  it('stores an empty guardrail model as undefined', () => {
    expect(withGuardrailField({ description: 'd', llm_model: 'm' }, 'llm_model', '')).toEqual({ description: 'd', llm_model: undefined });
  });

  it('routes async_execution to the task and condition to its flag value', () => {
    expect(applyAdvancedConfigChange(task(), 'async_execution', 1).async_execution).toBe(true);
    expect(applyAdvancedConfigChange(task(), 'condition', true).config.condition).toBe('is_data_missing');
    expect(applyAdvancedConfigChange(task(), 'condition', false).config.condition).toBeUndefined();
  });

  it('logs callback_config changes', () => {
    const log = vi.spyOn(console, 'log').mockImplementation(() => {});
    applyAdvancedConfigChange(task(), 'callback_config', { path: '/x' });
    expect(log).toHaveBeenCalledWith('TaskForm - Updating callback_config:', { path: '/x' });
    log.mockRestore();
  });

  it('shows the Advanced Configuration with its fixed fields', () => {
    expect(advancedConfigFor(task())).toMatchObject({ dependencies: [], output_file: null, output_parser: null, retry_on_fail: true });
  });
});
