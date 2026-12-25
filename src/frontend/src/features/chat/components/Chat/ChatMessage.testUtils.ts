/**
 * Shared harness for the ChatMessage component tests.
 *
 * `mocks` holds one factory per mocked module. Each test file loads this module
 * through `vi.hoisted` and passes the factories to its own `vi.mock` calls, so
 * the mocks stay declared (and hoisted) in the file that uses them. `appState`
 * is the mutable app-store state the appStore mock reads on every render.
 */
import { createContext } from 'react';
import type { ChatMessage as ChatMessageType } from '../../types/chat';
import {
  A2UIRendererStub,
  AgentCardStub,
  CrewActionsBarStub,
  CrewDetailCardStub,
  CrewListCardStub,
  FlowDetailCardStub,
  FlowListCardStub,
  GenieSpacePromptStub,
  GenieSpaceSelectorStub,
  HelpCardStub,
  InputVariablesPromptStub,
  MessageContentStub,
  TaskCardStub,
} from './ChatMessage.testStubs';

export const appState: { toolNameMap: Record<string, string> } = { toolNameMap: {} };

export const mocks = {
  messageContent: () => ({ default: MessageContentStub }),
  agentCard: () => ({ default: AgentCardStub }),
  taskCard: () => ({ default: TaskCardStub }),
  crewListCard: () => ({ default: CrewListCardStub }),
  flowListCard: () => ({ default: FlowListCardStub }),
  crewDetailCard: () => ({ default: CrewDetailCardStub }),
  flowDetailCard: () => ({ default: FlowDetailCardStub }),
  helpCard: () => ({ default: HelpCardStub }),
  genieSpaceSelector: () => ({ default: GenieSpaceSelectorStub }),
  crewActionsBar: () => ({ default: CrewActionsBarStub }),
  genieSpacePrompt: () => ({ default: GenieSpacePromptStub }),
  inputVariablesPrompt: () => ({ default: InputVariablesPromptStub }),
  a2ui: () => ({
    A2UIRenderer: A2UIRendererStub,
    DeckThemeContext: createContext({}),
    SurfaceChromeContext: createContext({ downloads: true }),
    getDeckTheme: () => ({ id: 'midnight' }),
    DEFAULT_DECK_THEME_ID: 'midnight',
    themeToDeck: (p: unknown) => p,
    themeToTokens: () => ({}),
  }),
  // Isolate ChatMessage from the workspace-themes fetch.
  a2uiThemes: () => ({ useA2uiThemes: () => null }),
  appStore: () => ({
    useAppStore: (selector: (s: unknown) => unknown) => selector({ toolNameMap: appState.toolNameMap }),
  }),
};

export const msg = (over: Partial<ChatMessageType>): ChatMessageType =>
  ({ id: 'm', role: 'assistant', content: 'body', timestamp: new Date(), ...over } as ChatMessageType);
