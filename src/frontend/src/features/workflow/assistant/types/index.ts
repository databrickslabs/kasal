import { Node, Edge } from 'reactflow';
import { Agent } from '../../../../types/workflow/agent';
import { Task } from '../../../../types/workflow/task';

export interface GeneratedAgent {
  name: string;
  role: string;
  goal: string;
  backstory: string;
  tools?: string[];
  /** Agent Skills, by name. */
  skills?: string[];
  advanced_config?: {
    llm?: string;
    [key: string]: unknown;
  };
}

export interface GeneratedTask {
  name: string;
  description: string;
  expected_output: string;
  tools?: string[];
  advanced_config?: {
    human_input?: boolean;
    async_execution?: boolean;
    [key: string]: unknown;
  };
}

export interface GeneratedCrew {
  agents?: Agent[];
  tasks?: Task[];
}

export interface ChatMessage {
  id: string;
  backendId?: string;
  type: 'user' | 'assistant' | 'execution' | 'trace' | 'result';
  content: string;
  timestamp: Date;
  intent?: string;
  confidence?: number;
  result?: unknown;
  isIntermediate?: boolean;
  eventSource?: string;
  eventContext?: string;
  eventType?: string;
  jobId?: string;
  metadata?: Record<string, unknown>;
  /** Loaded as a preview: `content` is cut (see loadFullMessageContent). Not persisted. */
  contentTruncated?: boolean;
  /** Full content length in characters, when `contentTruncated`. */
  contentLength?: number;
}

export interface ModelConfig {
  name: string;
  temperature?: number;
  context_window?: number;
  max_output_tokens?: number;
  enabled: boolean;
  provider?: string;
  /**
   * Whether this model accepts a native reasoning-effort budget. Derived
   * server-side from the same allow-list the engine uses, and ALREADY present
   * at runtime — `ModelService.getEnabledModels` sets it and the caller casts
   * its response to this type. Declaring it stops the composer's reasoning
   * control reading `undefined` and disabling itself on a model that does
   * support a budget. Same field as `types/config/models.ts`.
   */
  supports_reasoning_effort?: boolean;
}

export interface FlowDraft {
  name: string;
  message: string;
  nodes: Node[];
  edges: Edge[];
  missing_capabilities: string[];
}

export interface WorkflowChatProps {
  builderMode?: 'crew' | 'flow';
  onFlowGenerated?: (draft: FlowDraft) => void;
  layout?: 'panel' | 'canvas';
  onNodesGenerated?: (nodes: Node[], edges: Edge[]) => void;
  onLoadingStateChange?: (isLoading: boolean) => void;
  selectedModel?: string;
  selectedTools?: string[];
  isVisible?: boolean;
  setSelectedModel?: (model: string) => void;
  nodes?: Node[];
  edges?: Edge[];
  onExecuteCrew?: () => void;
  onToggleCollapse?: () => void;
  chatSessionId?: string;
  onOpenLogs?: (jobId: string) => void;
}