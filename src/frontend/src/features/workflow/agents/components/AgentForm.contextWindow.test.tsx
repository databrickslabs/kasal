import { vi, beforeEach, describe, it, expect } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import AgentForm from './AgentForm';
import { AgentService } from '../../../../api/workflow/AgentService';

// Mock AgentService
vi.mock('../../../../api/workflow/AgentService', () => ({
  AgentService: {
    createAgent: vi.fn().mockResolvedValue({
      id: 'new-agent-id',
      name: 'Test Agent',
      role: 'Test Role',
      goal: 'Test Goal',
      backstory: 'Test Backstory',
      tools: [],
    }),
    updateAgentFull: vi.fn().mockResolvedValue({
      id: 'agent-123',
      name: 'Updated Agent',
      role: 'Test Role',
      goal: 'Test Goal',
      backstory: 'Test Backstory',
      tools: [],
    }),
    getAgent: vi.fn(),
  },
}));

// Mock ToolService
vi.mock('../../../../api/tools/ToolService', () => ({
  ToolService: {
    listTools: vi.fn().mockResolvedValue([]),
  },
}));

// Mock ModelService with getInstance pattern
vi.mock('../../../../api/config/ModelService', () => ({
  ModelService: {
    getInstance: vi.fn(() => ({
      getActiveModels: vi.fn().mockResolvedValue({
        'test-model': {
          name: 'test-model',
          temperature: 0.7,
          context_window: 4096,
          max_output_tokens: 1024,
          enabled: true,
        },
        'databricks-llama-4-maverick': {
          name: 'databricks-llama-4-maverick',
          temperature: 0.7,
          context_window: 128000,
          max_output_tokens: 4096,
          enabled: true,
        },
      }),
    })),
  },
}));

// Mock LLMProviderService
vi.mock('../../api/LLMProviderService', () => ({
  LLMProviderService: {
    getInstance: vi.fn(() => ({
      listLLMProviders: vi.fn().mockResolvedValue([]),
    })),
  },
}));

// Mock GenerateService
vi.mock('../../../../api/workflow/GenerateService', () => ({
  GenerateService: {
    generateTemplates: vi.fn().mockResolvedValue({
      system_template: 'Generated system template',
      prompt_template: 'Generated prompt template',
      response_template: 'Generated response template',
    }),
  },
}));

// Mock DefaultMemoryBackendService
vi.mock('../../../../api/memory/DefaultMemoryBackendService', () => ({
  DefaultMemoryBackendService: {
    getInstance: vi.fn(() => ({
      getDefaultConfig: vi.fn().mockReturnValue(null),
    })),
  },
}));

// Mock DatabricksService
vi.mock('../../../../api/databricks/DatabricksService', () => ({
  DatabricksService: {
    getInstance: vi.fn(() => ({
      getDatabricksConfig: vi.fn().mockResolvedValue(null),
    })),
  },
}));

// Mock stores
vi.mock('../../../../store/agent', () => ({
  useAgentStore: () => ({
    updateAgent: vi.fn(),
  }),
}));

vi.mock('../../../../store/knowledgeConfigStore', () => ({
  useKnowledgeConfigStore: () => ({
    isMemoryBackendConfigured: true,
    isKnowledgeSourceEnabled: true,
  }),
}));

// Mock sub-components that are not relevant to these tests
vi.mock('../../../tools/components/configuration/GenieSpaceSelector', () => ({
  GenieSpaceSelector: () => <div data-testid="genie-space-selector">GenieSpaceSelector</div>,
}));

vi.mock('../../../tools/components/configuration/PerplexityConfigSelector', () => ({
  PerplexityConfigSelector: () => <div data-testid="perplexity-config-selector">PerplexityConfigSelector</div>,
}));

vi.mock('../../../tools/components/configuration/SerperConfigSelector', () => ({
  SerperConfigSelector: () => <div data-testid="serper-config-selector">SerperConfigSelector</div>,
}));

vi.mock('../../../tools/components/configuration/MCPServerSelector', () => ({
  MCPServerSelector: () => <div data-testid="mcp-server-selector">MCPServerSelector</div>,
}));

vi.mock('../../../help/best-practices/AgentBestPractices', () => ({
  default: () => <div data-testid="agent-best-practices">AgentBestPractices</div>,
}));

const savedAgent = {
  id: 'agent-123',
  name: 'Test Agent',
  role: 'Test Role',
  goal: 'Test Goal',
  backstory: 'Test Backstory',
  tools: [],
};

const renderForm = (respectContextWindow?: boolean) =>
  render(
    <AgentForm
      tools={[]}
      onCancel={vi.fn()}
      onAgentSaved={vi.fn()}
      initialData={{ ...savedAgent, respect_context_window: respectContextWindow }}
    />,
  );

const findSwitch = async () =>
  (await screen.findByLabelText('Respect Context Window')) as HTMLInputElement;

describe('AgentForm - Respect Context Window', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it.each([
    [false, false],
    [true, true],
    [undefined, true],
  ])('shows a saved value of %s as %s', async (saved, shown) => {
    renderForm(saved);

    expect((await findSwitch()).checked).toBe(shown);
  });

  it('keeps the setting off when the agent is saved again', async () => {
    renderForm(false);

    await userEvent.click(screen.getByRole('button', { name: /Save/i }));

    await waitFor(() => {
      expect(AgentService.updateAgentFull).toHaveBeenCalledWith(
        'agent-123',
        expect.objectContaining({ respect_context_window: false }),
      );
    });
  });
});
