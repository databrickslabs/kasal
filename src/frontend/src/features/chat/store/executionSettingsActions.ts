/**
 * Plain setters and toggles for the chat execution store: the composer's memory
 * and "+" picker selections, routing flags, and the activity placement. These
 * carry no logic beyond writing one slice of state.
 */
import type { ExecutionActions, ExecutionSet, ExecutionState } from './executionStoreTypes';

// The routing setters are declared on ExecutionState in the store's types.
export type SettingsActions = Pick<
  ExecutionActions,
  | 'setIsLoading'
  | 'setExecutionContext'
  | 'setChatCollapsed'
  | 'toggleChatCollapsed'
  | 'setWorkspaceMemory'
  | 'setMemoryEnabled'
  | 'setPreferExisting'
  | 'toggleMcpServer'
  | 'setSelectedMcpServers'
  | 'toggleAgentBricksEndpoint'
  | 'setSelectedAgentBricksEndpoints'
  | 'toggleSkill'
  | 'setSelectedSkills'
  | 'setActivityPlacement'
> &
  Pick<
    ExecutionState,
    'setRoutedCapability' | 'setHeldConversation' | 'setSkipContinuation'
  >;

/** Add `name` to a selection list, or remove it when it is already selected. */
function toggleName(list: string[], name: string): string[] {
  return list.includes(name) ? list.filter((n) => n !== name) : [...list, name];
}

/** The settings actions, bound to the store's set. */
export function createSettingsActions(set: ExecutionSet): SettingsActions {
  return {
    setIsLoading: (loading) => set({ isLoading: loading }),
    setExecutionContext: (ctx) => set({ executionContext: ctx }),
    setChatCollapsed: (collapsed) => set({ chatCollapsed: collapsed }),
    toggleChatCollapsed: () => set((s) => ({ chatCollapsed: !s.chatCollapsed })),
    setWorkspaceMemory: (value) => set({ workspaceMemory: value }),
    setMemoryEnabled: (value) => set({ memoryEnabled: value }),
    setPreferExisting: (preferExisting) => set({ preferExisting }),
    toggleMcpServer: (name) =>
      set((s) => ({ selectedMcpServers: toggleName(s.selectedMcpServers, name) })),
    setSelectedMcpServers: (names) => set({ selectedMcpServers: names }),
    toggleAgentBricksEndpoint: (name) =>
      set((s) => ({
        selectedAgentBricksEndpoints: toggleName(s.selectedAgentBricksEndpoints, name),
      })),
    setSelectedAgentBricksEndpoints: (names) => set({ selectedAgentBricksEndpoints: names }),
    toggleSkill: (name) => set((s) => ({ selectedSkills: toggleName(s.selectedSkills, name) })),
    setSelectedSkills: (names) => set({ selectedSkills: names }),
    setActivityPlacement: (placement) => set({ activityPlacement: placement }),
    setRoutedCapability: (name) => set({ routedCapability: name }),
    setHeldConversation: (name) => set({ heldConversation: name }),
    setSkipContinuation: (skip) => set({ skipContinuation: skip }),
  };
}
