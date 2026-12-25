import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import type { GenerationCompleteData } from '../../../types/dispatcher';
import type { PlanData, FlowData } from '../../../hooks/useDispatcher';

export interface ChatMessageProps {
  message: ChatMessageType;
  onCommand?: (command: string) => void;
  onExecuteCrew?: (plan: PlanData) => void;
  onExecuteFlow?: (flow: FlowData) => void;
  onExecuteGenerated?: (data: GenerationCompleteData, spaceId?: string) => void;
  /** Save this generated crew's plan to the catalog. Resolves to the saved name. */
  onSaveCrew?: (data: GenerationCompleteData, opts?: { overwrite?: boolean; spaceId?: string }) => Promise<{ id: string; name: string }>;
  /** Answer mode: distill a reusable crew from the conversation and save it. */
  onSaveAnswerToCatalog?: (sessionId?: string) => void | Promise<void>;
  /** Run the parked execution with the user-provided {variable} inputs. */
  onSubmitVariables?: (messageId: string, inputs: Record<string, string>) => void;
  /** "Use existing" matched nothing — switch the source back and build one. */
  onBuildInstead?: (messageId: string) => void;
}

/** The callbacks a result card may call back into. */
export type ChatMessageHandlers = Pick<
  ChatMessageProps,
  | 'onCommand'
  | 'onExecuteCrew'
  | 'onExecuteFlow'
  | 'onExecuteGenerated'
  | 'onSaveCrew'
  | 'onSaveAnswerToCatalog'
  | 'onSubmitVariables'
  | 'onBuildInstead'
>;

/** Per-message surface state shared by the inline A2UI card and the truncated result. */
export interface MessageSurfaceState {
  /** This message's surface is open in the side pane (inline copy hides). */
  isOpenInPane: boolean;
  /** Serialized size of the surface; drives the "Show" gate for oversized bodies. */
  surfaceChars: number;
  /** A result the session list left out; once "Show" loaded it, draw it open. */
  openedFull: boolean;
  setOpenedFull: (value: boolean) => void;
}
