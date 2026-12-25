/**
 * The workspace layout: the UI layout store's settings, and the margins and
 * pane widths they work out to on this screen.
 */
import { useShallow } from 'zustand/react/shallow';
import { useUILayoutStore } from '../../../../store/uiLayout';
import { useAppStore as useChatAppStore } from '../../../../features/chat/store/appStore';
import { useBuilderSessionMode } from '../../../sessions/useWorkspaceSessions';
import { useResponsiveLayout } from '../../../../hooks/workflow/useResponsiveLayout';

const useLayoutSettings = () => useUILayoutStore(useShallow(state => ({
  updateScreenDimensions: state.updateScreenDimensions,
  setChatPanelVisible: state.setChatPanelVisible,
  setExecutionHistoryVisible: state.setExecutionHistoryVisible,
  setUIStorePanelPosition: state.setPanelPosition,
  setUIStoreAreFlowsVisible: state.setAreFlowsVisible,
  leftSidebarBaseWidth: state.leftSidebarBaseWidth,
  rightSidebarWidth: state.rightSidebarWidth,
  executionHistoryHeight: state.executionHistoryHeight,
  showChatPanel: state.chatPanelVisible,
  showRunHistory: state.executionHistoryVisible,
  assistantPanelVisible: state.assistantPanelVisible,
  flowPanelTab: state.flowPanelTab,
  assistantPanelSide: state.assistantPanelSide,
  setAssistantPanelVisible: state.setAssistantPanelVisible,
  assistantResponseFocused: state.assistantResponseFocused,
  assistantPanelRatio: state.assistantPanelRatio,
  setAssistantPanelRatio: state.setAssistantPanelRatio,
  panelPosition: state.panelPosition,
  areFlowsVisible: state.areFlowsVisible,
  appMode: state.appMode,
})));

type LayoutSettings = ReturnType<typeof useLayoutSettings>;

// Which panes the conversation drawer shows.
const paneVisibility = (settings: LayoutSettings) => ({
  // Responses take the drawer over while focused and it is open
  responseFocused: settings.assistantResponseFocused && settings.showRunHistory,
  showingResponses: settings.assistantPanelVisible && (!settings.areFlowsVisible || settings.flowPanelTab === 'responses'),
  showingCrews: settings.areFlowsVisible && settings.flowPanelTab === 'crews',
});

// The canvas column's margins: the sidebars, plus the conversation drawer on its side.
const canvasMargins = (
  settings: LayoutSettings,
  sessionSidebarWidth: number,
  responseFocused: boolean,
  isCompact: boolean,
) => {
  const responseMainWidth = (window.innerWidth - sessionSidebarWidth - settings.rightSidebarWidth) * settings.assistantPanelRatio;
  const focusedOn = (side: 'left' | 'right') => responseFocused && settings.assistantPanelSide === side;
  const drawerWidth = focusedOn('right') ? responseMainWidth : (responseFocused ? 0 : 268);
  return {
    responseMainWidth,
    // Always reserve sidebar space
    effectiveLeftMargin: sessionSidebarWidth + (!isCompact && focusedOn('left') ? responseMainWidth : 0),
    contentMarginRight: settings.rightSidebarWidth + (!isCompact && settings.showRunHistory ? drawerWidth : 0),
  };
};

export const useWorkspaceLayout = () => {
  const settings = useLayoutSettings();
  useBuilderSessionMode();
  const sessionSidebarOpen = useChatAppStore(state => state.sidebarOpen);
  const sessionSidebarWidth = sessionSidebarOpen ? 256 : settings.leftSidebarBaseWidth;

  // Responsive layout — computed overrides, never mutates the store
  const { isCompact, isMobile } = useResponsiveLayout();
  const panes = paneVisibility(settings);

  return {
    ...settings,
    ...panes,
    ...canvasMargins(settings, sessionSidebarWidth, panes.responseFocused, isCompact),
    sessionSidebarWidth,
    isCompact,
    isMobile,
    effectiveChatVisible: settings.showChatPanel, // Always respect user toggle
    // Chat mode swaps the crew/flow canvas for the embedded chat workspace.
    isChatMode: settings.appMode === 'chat',
  };
};

export type WorkspaceLayout = ReturnType<typeof useWorkspaceLayout>;
