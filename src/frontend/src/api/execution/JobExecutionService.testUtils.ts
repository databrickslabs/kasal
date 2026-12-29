/**
 * Shared mocks and test-data factories for the JobExecutionService test files.
 *
 * Each test file registers the module mocks with
 * `vi.mock(path, async () => (await import('./JobExecutionService.testUtils')).xxxModule())`.
 * Only types come from JobExecutionService and reactflow, so loading this
 * module from a mock factory pulls in nothing that is being mocked.
 */
import { vi } from 'vitest';
import type { JobResponse } from './JobExecutionService';
import type { Node, Edge } from 'reactflow';

// ---------------------------------------------------------------------------
// Module factories
// ---------------------------------------------------------------------------

export const apiClientModule = () => {
  const apiClient = {
    get: vi.fn(),
    post: vi.fn(),
    put: vi.fn(),
    delete: vi.fn(),
    patch: vi.fn(),
  };
  return { apiClient, default: apiClient };
};

export const modelServiceModule = () => ({
  ModelService: {
    getInstance: vi.fn(() => ({
      getActiveModels: vi.fn().mockResolvedValue({}),
      getActiveModelsSync: vi.fn().mockReturnValue({}),
    })),
  },
});

export const flowConfigBuilderModule = () => ({
  buildFlowConfiguration: vi.fn(() => ({
    listeners: [],
    actions: [],
    startingPoints: [],
  })),
});

// Mock axios for isAxiosError
export const axiosModule = () => ({
  default: {
    isAxiosError: vi.fn((error: unknown) => {
      return error !== null && typeof error === 'object' && 'isAxiosError' in error;
    }),
  },
  isAxiosError: vi.fn((error: unknown) => {
    return error !== null && typeof error === 'object' && 'isAxiosError' in error;
  }),
});

// ---------------------------------------------------------------------------
// Test data factories
// ---------------------------------------------------------------------------

export const createMockAgentNode = (
  id: string,
  overrides: Partial<Node['data']> = {}
): Node => ({
  id,
  type: 'agentNode',
  position: { x: 0, y: 0 },
  data: {
    role: 'Test Agent',
    goal: 'Test goal',
    backstory: 'Test backstory',
    tools: [],
    ...overrides,
  },
});

export const createMockTaskNode = (
  id: string,
  overrides: Partial<Node['data']> = {}
): Node => ({
  id,
  type: 'taskNode',
  position: { x: 100, y: 0 },
  data: {
    description: 'Test task description',
    expected_output: 'Test expected output',
    tools: [],
    config: {},
    ...overrides,
  },
});

export const createMockEdge = (source: string, target: string): Edge => ({
  id: `edge-${source}-${target}`,
  source,
  target,
});

export const createMockJobResponse = (
  overrides: Partial<JobResponse> = {}
): JobResponse => ({
  job_id: 'test-job-123',
  execution_id: 'exec-456',
  status: 'running',
  created_at: '2024-01-01T00:00:00Z',
  result: {
    output: 'Test output',
    task_results: [],
  },
  error: null,
  ...overrides,
});
