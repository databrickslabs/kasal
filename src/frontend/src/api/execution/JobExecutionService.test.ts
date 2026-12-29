/**
 * Unit tests for JobExecutionService: the llm_guardrail execution config, getJobStatus,
 * error handling and per-agent LLM overrides.
 *
 * inject_date / date_format handling lives in JobExecutionService.dateFields.test.ts.
 * Shared mocks and factories live in JobExecutionService.testUtils.ts.
 */
import { vi, Mock, beforeEach, afterEach, describe, it, expect } from 'vitest';
import { JobExecutionService } from './JobExecutionService';
import { apiClient } from '../../shared/api/client';
import { ModelService } from '../config/ModelService';
import { AgentYaml } from '../../types/workflow/crewPayload';
import {
  createMockAgentNode,
  createMockTaskNode,
  createMockEdge,
  createMockJobResponse,
} from './JobExecutionService.testUtils';

// Mock dependencies
vi.mock('../../shared/api/client', async () => (await import('./JobExecutionService.testUtils')).apiClientModule());
vi.mock('../config/ModelService', async () => (await import('./JobExecutionService.testUtils')).modelServiceModule());
vi.mock('../../utils/flowConfigBuilder', async () => (await import('./JobExecutionService.testUtils')).flowConfigBuilderModule());
vi.mock('axios', async () => (await import('./JobExecutionService.testUtils')).axiosModule());

describe('JobExecutionService', () => {
  let service: JobExecutionService;

  beforeEach(() => {
    vi.clearAllMocks();
    service = new JobExecutionService();
  });

  afterEach(() => {
    vi.resetAllMocks();
  });

  // ===========================================================================
  // LLM Guardrail Execution Config Tests
  // ===========================================================================

  describe('llm_guardrail execution config', () => {
    it('should set guardrail as JSON string in tasks_yaml when llm_guardrail toggle is ON', async () => {
      const agentNode = createMockAgentNode('agent-gr-1', {
        role: 'Researcher',
        goal: 'Research topics',
        backstory: 'Expert researcher',
      });
      const taskNode = createMockTaskNode('task-gr-1', {
        description: 'Research AI trends',
        expected_output: 'A report with 5 sources',
        config: {
          llm_guardrail: {
            description: 'Validate output contains at least 5 sources',
            llm_model: 'databricks-claude-sonnet-4-5'
          }
        }
      });
      const edge = createMockEdge('agent-gr-1', 'task-gr-1');

      const mockResponse = createMockJobResponse();
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      await service.executeJob([agentNode, taskNode], [edge]);

      expect(apiClient.post).toHaveBeenCalledTimes(1);
      const callArgs = (apiClient.post as Mock).mock.calls[0];
      const config = callArgs[1];
      const taskName = Object.keys(config.tasks_yaml).find(k => k.includes('task-gr-1') || k.includes('task_gr'));

      expect(taskName).toBeDefined();
      // LLM guardrail is serialized to the guardrail field as a JSON string
      expect(config.tasks_yaml[taskName!].guardrail).toBe(
        JSON.stringify({
          description: 'Validate output contains at least 5 sources',
          llm_model: 'databricks-claude-sonnet-4-5'
        })
      );
    });

    it('should NOT set guardrail when llm_guardrail toggle is OFF (null in config)', async () => {
      const agentNode = createMockAgentNode('agent-gr-2', {
        role: 'Writer',
        goal: 'Write content',
        backstory: 'Content writer',
      });
      const taskNode = createMockTaskNode('task-gr-2', {
        description: 'Write an article',
        expected_output: 'A well-written article',
        config: {
          llm_guardrail: null
        }
      });
      const edge = createMockEdge('agent-gr-2', 'task-gr-2');

      const mockResponse = createMockJobResponse();
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      await service.executeJob([agentNode, taskNode], [edge]);

      const callArgs = (apiClient.post as Mock).mock.calls[0];
      const config = callArgs[1];
      const taskName = Object.keys(config.tasks_yaml).find(k => k.includes('task-gr-2') || k.includes('task_gr'));

      expect(taskName).toBeDefined();
      expect(config.tasks_yaml[taskName!].guardrail).toBeUndefined();
    });

    it('should NOT set guardrail when config has no llm_guardrail key', async () => {
      const agentNode = createMockAgentNode('agent-gr-3', {
        role: 'Analyst',
        goal: 'Analyze data',
        backstory: 'Data analyst',
      });
      const taskNode = createMockTaskNode('task-gr-3', {
        description: 'Analyze market trends',
        expected_output: 'Analysis report',
        config: {
          cache_response: false,
          retry_on_fail: true
          // No llm_guardrail key at all
        }
      });
      const edge = createMockEdge('agent-gr-3', 'task-gr-3');

      const mockResponse = createMockJobResponse();
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      await service.executeJob([agentNode, taskNode], [edge]);

      const callArgs = (apiClient.post as Mock).mock.calls[0];
      const config = callArgs[1];
      const taskName = Object.keys(config.tasks_yaml).find(k => k.includes('task-gr-3') || k.includes('task_gr'));

      expect(taskName).toBeDefined();
      expect(config.tasks_yaml[taskName!].guardrail).toBeUndefined();
    });

    it('should overwrite code guardrail with llm_guardrail when both are present', async () => {
      const agentNode = createMockAgentNode('agent-gr-4', {
        role: 'Validator',
        goal: 'Validate data',
        backstory: 'Data validator',
      });
      const taskNode = createMockTaskNode('task-gr-4', {
        description: 'Validate customer data',
        expected_output: 'Validation report',
        config: {
          guardrail: '{"type": "data_quality", "checks": ["completeness"]}',
          llm_guardrail: {
            description: 'Validate report is comprehensive',
            llm_model: 'databricks-claude-sonnet-4-5'
          }
        }
      });
      const edge = createMockEdge('agent-gr-4', 'task-gr-4');

      const mockResponse = createMockJobResponse();
      (apiClient.post as Mock).mockResolvedValue({ data: mockResponse });

      await service.executeJob([agentNode, taskNode], [edge]);

      const callArgs = (apiClient.post as Mock).mock.calls[0];
      const config = callArgs[1];
      const taskName = Object.keys(config.tasks_yaml).find(k => k.includes('task-gr-4') || k.includes('task_gr'));

      expect(taskName).toBeDefined();
      // LLM guardrail overwrites the code guardrail since both map to the same field
      expect(config.tasks_yaml[taskName!].guardrail).toBe(
        JSON.stringify({
          description: 'Validate report is comprehensive',
          llm_model: 'databricks-claude-sonnet-4-5'
        })
      );
    });
  });

  describe('getJobStatus', () => {
    it('should fetch job status correctly', async () => {
      const mockResponse = createMockJobResponse({
        job_id: 'job-test-status',
        status: 'completed',
      });
      (apiClient.get as Mock).mockResolvedValue({ data: mockResponse });

      const result = await service.getJobStatus('job-test-status');

      expect(apiClient.get).toHaveBeenCalledWith('/executions/job-test-status');
      expect(result.job_id).toBe('job-test-status');
      expect(result.status).toBe('completed');
    });
  });

  describe('error handling', () => {
    it('should throw error when no agents are configured for crew execution', async () => {
      const taskNode = createMockTaskNode('task-only');

      await expect(
        service.executeJob([taskNode], [], undefined, 'crew')
      ).rejects.toThrow('No agents configured');
    });

    it('should throw error when no tasks are configured for crew execution', async () => {
      const agentNode = createMockAgentNode('agent-only', {
        inject_date: true,
      });

      await expect(
        service.executeJob([agentNode], [], undefined, 'crew')
      ).rejects.toThrow('No tasks configured');
    });
  });

  // ===========================================================================
  // Per-agent LLM overrides (Agent form)
  // ===========================================================================

  describe('per-agent LLM overrides', () => {
    const runWith = async (agentData: Record<string, unknown>, models: Record<string, unknown> = {}) => {
      (ModelService.getInstance as Mock).mockReturnValueOnce({
        getActiveModels: vi.fn().mockResolvedValue(models),
        getActiveModelsSync: vi.fn().mockReturnValue(models),
      });
      const svc = new JobExecutionService();
      const agentNode = createMockAgentNode('agent-o', { llm: 'kat', ...agentData });
      const taskNode = createMockTaskNode('task-o');
      (apiClient.post as Mock).mockResolvedValue({ data: createMockJobResponse() });
      await svc.executeJob([agentNode, taskNode], [createMockEdge('agent-o', 'task-o')]);
      const config = (apiClient.post as Mock).mock.calls[0][1];
      return config.agents_yaml['agent_agent-o'] as AgentYaml;
    };

    it('does not send LLM overrides from node data — the backend reads the saved agent', async () => {
      // Node data is a copy, and older code stamped max_tokens onto it (the
      // catalogue value, or 2000 when the model was unknown). Sending that
      // would turn a stale stamp into a live override.
      const agent = await runWith({
        max_tokens: 2000,
        temperature: 40,
        thinking_budget_tokens: 2048,
        thinking_effort: 'high',
      });
      for (const key of ['max_tokens', 'temperature', 'thinking_budget_tokens', 'reasoning_effort']) {
        expect(key in agent).toBe(false);
      }
    });

    it('no longer stamps the model\'s max_output_tokens onto an agent that set none', async () => {
      // Stamping the catalogue value made "not set" and "set to the model's
      // value" indistinguishable, so no override could ever apply. The model's
      // context window is still copied — that one is not an override.
      const agent = await runWith({}, { kat: { max_output_tokens: 8192, context_window: 131072 } });
      expect('max_tokens' in agent).toBe(false);
      expect(agent.max_context_window_size).toBe(131072);
    });
  });
});
