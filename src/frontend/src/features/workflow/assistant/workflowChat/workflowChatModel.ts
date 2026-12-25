import type { RefObject } from 'react';
import type { KnowledgeFileUploadHandle } from '../KnowledgeFileUpload';
import type { useChatSession } from '../hooks/useChatSession';
import type { useKnowledgeUploadWiring } from '../hooks/useKnowledgeUploadWiring';
import type { ChatMessage, WorkflowChatProps } from '../types';
import type { SetChatMessages } from './builderMessages';
import type { ComposerColors } from './composerPalette';
import type { ComposerActions } from './useComposerActions';
import type { ComposerDraft } from './useComposerDraft';
import type { GenerationCapabilities } from './useGenerationCapabilities';
import type { MessageScroll } from './useMessageScroll';
import type { ModelOptions } from './useModelOptions';
import type { SlashMenu } from './useSlashMenu';

type Defaulted = 'layout' | 'builderMode' | 'selectedModel' | 'selectedTools' | 'isVisible' | 'nodes' | 'edges';

/** WorkflowChat's props with their defaults applied. */
export type ResolvedWorkflowChatProps = Required<Pick<WorkflowChatProps, Defaulted>>
  & Omit<WorkflowChatProps, Defaulted | 'chatSessionId'>
  & { providedChatSessionId?: string };

/** Everything the builder assistant's views render from. */
export interface WorkflowChatModel {
  props: ResolvedWorkflowChatProps;
  composer: ComposerDraft;
  slash: SlashMenu;
  session: ReturnType<typeof useChatSession>;
  capabilities: GenerationCapabilities;
  messages: ChatMessage[];
  setMessages: SetChatMessages;
  executingJobId: string | null;
  generationTraceId: string | null;
  scroll: MessageScroll;
  actions: ComposerActions;
  modelOptions: ModelOptions;
  dark: boolean;
  colors: ComposerColors;
  showSessionList: boolean;
  setShowSessionList: (open: boolean) => void;
  chatPanelSide: 'left' | 'right';
  setChatPanelSide: (side: 'left' | 'right') => void;
  knowledgeUploadRef: RefObject<KnowledgeFileUploadHandle>;
  knowledgeUploadWiring: ReturnType<typeof useKnowledgeUploadWiring>;
}
