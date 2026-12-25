import type { WorkflowChatProps } from '../types';

type Defaulted = 'layout' | 'builderMode' | 'selectedModel' | 'selectedTools' | 'isVisible' | 'nodes' | 'edges';

/** WorkflowChat's props with their defaults applied. */
export type ResolvedWorkflowChatProps = Required<Pick<WorkflowChatProps, Defaulted>>
  & Omit<WorkflowChatProps, Defaulted | 'chatSessionId'>
  & { providedChatSessionId?: string };
