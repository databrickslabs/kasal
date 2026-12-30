import { useEffect, useRef, useMemo } from 'react';
import { Node, Edge, ReactFlowInstance } from 'reactflow';
import { ShortcutConfig } from '../../types/config/shortcuts';
import { useRunResult } from './useExecutionResult';
import { useRunHistory } from './useExecutionHistory';
import { useShallow } from 'zustand/react/shallow';
import { useWorkflowStore } from '../../store/workflow';
import { useCrewExecutionStore } from '../../store/crewExecution';
import shortcutManager from '../../utils/shortcutManager';

/**
 * Default shortcut configurations
 */
export const DEFAULT_SHORTCUTS: ShortcutConfig[] = [
  // Canvas Operations
  { action: 'deleteSelected', keys: ['Delete'], description: 'Delete selected nodes or edges' },
  { action: 'deleteSelected', keys: ['Backspace'], description: 'Delete selected nodes or edges' },
  { action: 'clearCanvas', keys: ['d', 'd'], description: 'Clear entire canvas' },
  { action: 'fitView', keys: ['v', 'f'], description: 'Fit view to all nodes (vim-style)' },
  { action: 'fitView', keys: ['Control', '0'], description: 'Fit view to all nodes' },
  { action: 'zoomIn', keys: ['Control', '='], description: 'Zoom in' },
  { action: 'zoomOut', keys: ['Control', '-'], description: 'Zoom out' },

  // Edit Operations
  { action: 'undo', keys: ['Control', 'z'], description: 'Undo the last canvas change (add, delete, move, connect)' },
  { action: 'redo', keys: ['Control', 'Shift', 'z'], description: 'Redo the last undone change' },
  { action: 'redo', keys: ['Control', 'y'], description: 'Redo the last undone change' },
  { action: 'selectAll', keys: ['Control', 'a'], description: 'Select all nodes (Shift+drag selects some)' },
  { action: 'copy', keys: ['Control', 'c'], description: 'Copy the selected agents, tasks or crews' },
  { action: 'paste', keys: ['Control', 'v'], description: 'Paste them as new copies' },

  // Connection Operations
  { action: 'generateConnections', keys: ['c', 'c'], description: 'Generate connections between agents and tasks' },

  // Crew Operations
  { action: 'openSaveCrew', keys: ['s', 's'], description: 'Open Save Crew dialog' },
  { action: 'openSaveCrew', keys: ['Control', 's'], description: 'Open Save Crew dialog' },
  { action: 'executeCrew', keys: ['e', 'c'], description: 'Execute Crew' },
  { action: 'executeFlow', keys: ['e', 'f'], description: 'Execute Flow' },
  { action: 'showRunResult', keys: ['s', 'r'], description: 'Show Run Result dialog' },
  { action: 'openCrewFlowDialog', keys: ['l', 'c'], description: 'Open Crew/Flow selection dialog' },
  { action: 'openFlowDialog', keys: ['l', 'f'], description: 'Open Flow selection dialog' },

  // Agent Configuration
  { action: 'changeLLMForAllAgents', keys: ['l', 'l', 'm'], description: 'Change LLM model for all agents' },
  { action: 'changeMaxRPMForAllAgents', keys: ['m', 'a', 'x', 'r'], description: 'Change Max RPM for all agents' },
  { action: 'changeToolsForAllAgents', keys: ['t', 'o', 'o', 'l'], description: 'Change tools for all agents' },

  // Quick Access Dialogs
  { action: 'openLLMDialog', keys: ['l', 'l', 'm'], description: 'Open LLM Selection dialog' },
  { action: 'openToolDialog', keys: ['t', 'o', 'o', 'l'], description: 'Open Tool Selection dialog' },
  { action: 'openMaxRPMDialog', keys: ['m', 'a', 'x', 'r'], description: 'Open Max RPM Selection dialog' },
  { action: 'openMCPConfigDialog', keys: ['m', 'c', 'p', 's'], description: 'Open MCP Configuration dialog' },
];

interface UseShortcutsOptions {
  shortcuts?: ShortcutConfig[];
  flowInstance?: ReactFlowInstance | null;
  onDeleteSelected?: (selectedNodes: Node[], selectedEdges: Edge[]) => void;
  onClearCanvas?: () => void;
  // These return false when there was nothing to do: the browser keeps the key.
  onUndo?: () => boolean;
  onRedo?: () => boolean;
  onSelectAll?: () => boolean;
  onCopy?: () => boolean;
  onPaste?: () => boolean;
  onZoomIn?: () => void;
  onZoomOut?: () => void;
  onFitView?: () => void;
  onGenerateConnections?: () => void;
  onOpenSaveCrew?: () => void;
  onExecuteCrew?: () => void;
  onExecuteFlow?: () => void;
  onOpenCrewFlowDialog?: () => void;
  onOpenFlowDialog?: () => void;
  onChangeLLMForAllAgents?: () => void;
  onChangeMaxRPMForAllAgents?: () => void;
  onChangeToolsForAllAgents?: () => void;
  onOpenLLMDialog?: () => void;
  onOpenToolDialog?: () => void;
  onOpenMaxRPMDialog?: () => void;
  onOpenMCPConfigDialog?: () => void;
  disabled?: boolean;
  useWorkflowStore?: boolean;
  instanceId?: string; // Unique identifier for this hook instance
  priority?: number; // Priority for this instance (higher = more important)
}

/**
 * Custom hook for handling keyboard shortcuts in canvas components
 */
const useShortcuts = ({
  shortcuts = DEFAULT_SHORTCUTS,
  flowInstance,
  onDeleteSelected,
  onClearCanvas,
  onUndo,
  onRedo,
  onSelectAll,
  onCopy,
  onPaste,
  onZoomIn,
  onZoomOut,
  onFitView,
  onGenerateConnections,
  onOpenSaveCrew,
  onExecuteCrew,
  onExecuteFlow,
  onOpenCrewFlowDialog,
  onOpenFlowDialog,
  onChangeLLMForAllAgents,
  onChangeMaxRPMForAllAgents,
  onChangeToolsForAllAgents,
  onOpenLLMDialog,
  onOpenToolDialog,
  onOpenMaxRPMDialog,
  onOpenMCPConfigDialog,
  disabled = false,
  useWorkflowStore: enableWorkflowStore = false,
  instanceId = 'default',
  priority = 0
}: UseShortcutsOptions) => {
  // Store the current key sequence
  const keySequence = useRef<string[]>([]);
  const sequenceTimer = useRef<NodeJS.Timeout | null>(null);
  const handlerRef = useRef<HandlerMap | null>(null);
  const isActiveInstance = useRef<boolean>(false);

  // Sequence timeout duration in milliseconds
  const SEQUENCE_TIMEOUT = 1000;

  const { showRunResult } = useRunResult();
  const { runs, fetchRuns } = useRunHistory();

  // Get workflow state and actions from the store if enabled
  // Pick only the fields used here: a whole-store subscription re-rendered
  // both canvases on every unrelated workflow/crew-execution update.
  const {
    nodes: workflowNodes,
    edges: workflowEdges,
    setNodes,
    setEdges,
    clearWorkflow,
  } = useWorkflowStore(useShallow(state => ({
    nodes: state.nodes,
    edges: state.edges,
    setNodes: state.setNodes,
    setEdges: state.setEdges,
    clearWorkflow: state.clearWorkflow,
  })));

  // Get crew execution actions
  const {
    executeCrew: executeCrewAction,
    executeFlow: executeFlowAction,
    setErrorMessage,
    setShowError
  } = useCrewExecutionStore(useShallow(state => ({
    executeCrew: state.executeCrew,
    executeFlow: state.executeFlow,
    setErrorMessage: state.setErrorMessage,
    setShowError: state.setShowError,
  })));

  // Memoize nodes and edges to prevent unnecessary re-renders
  const nodes = useMemo(() => workflowNodes, [workflowNodes]);
  const edges = useMemo(() => workflowEdges, [workflowEdges]);

  // Memoize the filter functions to prevent unnecessary re-renders
  const filterNodes = useMemo(() => {
    return (node: Node, selectedNodes: Node[]) => !selectedNodes.some(n => n.id === node.id);
  }, []);

  const filterEdges = useMemo(() => {
    return (edge: Edge, selectedEdges: Edge[]) => !selectedEdges.some(e => e.id === edge.id);
  }, []);

  // Define the type for the handlers object
  type HandlerMap = {
    [key: string]: () => void | boolean | Promise<void>;
  };

  // Memoize the handler map to prevent unnecessary re-renders
  const handlers: HandlerMap = useMemo(() => {
    // Helper function to validate crew execution requirements
    const validateCrewExecution = (currentNodes: Node[]): boolean => {
      const hasAgentNodes = currentNodes.some(node => node.type === 'agentNode');
      const hasTaskNodes = currentNodes.some(node => node.type === 'taskNode');

      if (!hasAgentNodes || !hasTaskNodes) {
        setErrorMessage('Crew execution requires at least one agent and one task node');
        setShowError(true);
        return false;
      }

      return true;
    };

    // Helper function to validate agent nodes existence
    const validateAgentNodes = (currentNodes: Node[]): boolean => {
      const hasAgentNodes = currentNodes.some(node => node.type === 'agentNode');

      if (!hasAgentNodes) {
        setErrorMessage('This operation requires at least one agent node');
        setShowError(true);
        return false;
      }

      return true;
    };

    const baseHandlers: HandlerMap = {
      'deleteSelected': () => {
        if (onDeleteSelected && flowInstance) {
          const selectedNodes = flowInstance.getNodes().filter(node => node.selected);
          const selectedEdges = flowInstance.getEdges().filter(edge => edge.selected);
          onDeleteSelected(selectedNodes, selectedEdges);
        } else if (enableWorkflowStore && flowInstance) {
          const selectedNodes = flowInstance.getNodes().filter(node => node.selected);
          const selectedEdges = flowInstance.getEdges().filter(edge => edge.selected);

          if (selectedNodes.length > 0) {
            setNodes(nodes.filter(node => filterNodes(node, selectedNodes)));
          }

          if (selectedEdges.length > 0) {
            setEdges(edges.filter(edge => filterEdges(edge, selectedEdges)));
          }
        }
      },
      'clearCanvas': () => {
        if (onClearCanvas) {
          onClearCanvas();
        } else if (enableWorkflowStore) {
          // Ensure both nodes and edges are cleared
          setNodes([]);
          setEdges([]);
          clearWorkflow();
        }
      },
      'fitView': () => onFitView?.(),
      'openSaveCrew': () => onOpenSaveCrew?.(),
      'executeCrew': async () => {
        if (onExecuteCrew) {
          onExecuteCrew();
        } else if (nodes && edges) {
          try {
            if (validateCrewExecution(nodes)) {
              await executeCrewAction(nodes, edges);
            }
          } catch (error) {
            console.error('Error executing crew:', error);
            setErrorMessage(error instanceof Error ? error.message : 'Error executing crew');
            setShowError(true);
          }
        }
      },
      'executeFlow': async () => {
        if (onExecuteFlow) {
          onExecuteFlow();
        } else if (nodes && edges) {
          await executeFlowAction(nodes, edges);
        }
      },
      'showRunResult': async () => {
        await fetchRuns();
        if (runs[0]) {
          showRunResult(runs[0]);
        }
      },
      'openCrewFlowDialog': () => onOpenCrewFlowDialog?.(),
      'openFlowDialog': () => onOpenFlowDialog?.(),
      'undo': () => onUndo?.() ?? false,
      'redo': () => onRedo?.() ?? false,
      'selectAll': () => onSelectAll?.() ?? false,
      'copy': () => onCopy?.() ?? false,
      'paste': () => onPaste?.() ?? false,
      'zoomIn': () => onZoomIn?.(),
      'zoomOut': () => onZoomOut?.(),
      'generateConnections': () => onGenerateConnections?.(),
      'changeLLMForAllAgents': () => {
        if (onChangeLLMForAllAgents) {
          onChangeLLMForAllAgents();
        } else if (nodes) {
          if (validateAgentNodes(nodes)) {
            onOpenLLMDialog?.();
          }
        }
      },
      'changeMaxRPMForAllAgents': () => {
        if (onChangeMaxRPMForAllAgents) {
          onChangeMaxRPMForAllAgents();
        } else if (nodes) {
          if (validateAgentNodes(nodes)) {
            onOpenMaxRPMDialog?.();
          }
        }
      },
      'changeToolsForAllAgents': () => {
        if (onChangeToolsForAllAgents) {
          onChangeToolsForAllAgents();
        } else if (nodes) {
          if (validateAgentNodes(nodes)) {
            onOpenToolDialog?.();
          }
        }
      },
      'openLLMDialog': () => onOpenLLMDialog?.(),
      'openToolDialog': () => onOpenToolDialog?.(),
      'openMaxRPMDialog': () => onOpenMaxRPMDialog?.(),
      'openMCPConfigDialog': () => onOpenMCPConfigDialog?.()
    };

    return baseHandlers;
  }, [
    onDeleteSelected, flowInstance, enableWorkflowStore, nodes, edges, setNodes, setEdges, filterNodes, filterEdges,
    onClearCanvas, clearWorkflow, onFitView,
    onOpenSaveCrew, onExecuteCrew, onExecuteFlow, onOpenCrewFlowDialog, onOpenFlowDialog, onUndo, onRedo, onSelectAll,
    onCopy, onPaste, onZoomIn, onZoomOut, onGenerateConnections,
    onChangeLLMForAllAgents, onChangeMaxRPMForAllAgents, onChangeToolsForAllAgents,
    onOpenLLMDialog, onOpenToolDialog, onOpenMaxRPMDialog, onOpenMCPConfigDialog,
    executeCrewAction, executeFlowAction,
    showRunResult, fetchRuns, runs, setErrorMessage, setShowError
  ]);

  // Keep the handlerRef updated with the latest handlers
  useEffect(() => {
    handlerRef.current = handlers;
  }, [handlers]);

  // Register/unregister with the shortcut manager
  useEffect(() => {
    // Register this instance with the manager
    const shouldBeActive = shortcutManager.register(instanceId, priority);
    isActiveInstance.current = shouldBeActive;


    return () => {
      // Unregister when unmounting
      shortcutManager.unregister(instanceId);
    };
  }, [instanceId, priority, shortcuts]);

  // Add and remove event listeners
  useEffect(() => {

    // Create stable references to the values used in the effect
    const currentDisabled = disabled;
    const currentShortcuts = shortcuts;
    const currentInstanceId = instanceId;

    // console.log('useShortcuts - Render cycle dependencies:', {
    //   handlersKeys: Object.keys(handlerRef.current || {}),
    //   disabledValue: currentDisabled,
    //   shortcutsCount: currentShortcuts.length,
    //   instanceId: currentInstanceId
    // });

    const handleKeyDown = (event: KeyboardEvent) => {

      // Check if this instance is active
      if (!shortcutManager.isActive(currentInstanceId)) {
        return;
      }

      if (currentDisabled) {
        return;
      }

      // Check if a dialog is open
      const hasOpenDialog = document.querySelector('.MuiDialog-root') !== null;
      if (hasOpenDialog) {
        return;
      }

      // Check if an input field is focused to allow normal copy/paste/cut operations
      const activeElement = document.activeElement;
      const isInputFocused = activeElement && (
        activeElement.tagName === 'INPUT' ||
        activeElement.tagName === 'TEXTAREA' ||
        (activeElement as HTMLElement).contentEditable === 'true' ||
        activeElement.closest('.MuiTextField-root') !== null ||
        activeElement.closest('[contenteditable]') !== null
      );



      // Check if there's any text selection for copy operations
      const selection = window.getSelection();
      const hasTextSelection = selection && selection.toString().length > 0;


      // Allow default browser behavior for copy/paste/cut in input fields or when text is selected
      if ((isInputFocused || hasTextSelection) && (event.ctrlKey || event.metaKey) && ['c', 'v', 'x', 'a'].includes(event.key.toLowerCase())) {

        return;
      }

      // While the user is typing in a text field, keys belong to that field, not
      // to the canvas. Without this, single-key shortcuts still fire while you
      // rename a session/crew/flow or type an approval comment — Backspace/Delete
      // ran onClearCanvas/onDeleteSelected ("Canvas cleared: removed N nodes…")
      // and every keystroke re-rendered the canvas, which is the typing lag.
      if (isInputFocused) {
        return;
      }

      // Build current key combination including modifiers
      const currentCombination: string[] = [];
      if (event.ctrlKey || event.metaKey) currentCombination.push('Control');
      if (event.shiftKey) currentCombination.push('Shift');
      if (event.altKey) currentCombination.push('Alt');

      // Add the main key (but not if it's a modifier key itself)
      if (!['Control', 'Shift', 'Alt', 'Meta'].includes(event.key)) {
        currentCombination.push(event.key);
      }



      // First check for modifier key combinations (like Ctrl+=, Ctrl+-). Both
      // ways round: Ctrl+D holds every key of "d d", and it cleared the canvas.
      const pressed = new Set(currentCombination.map(key => key.toLowerCase()));
      const modifierShortcut = currentShortcuts.find(shortcut => {
        const keys = new Set(shortcut.keys.map(key => key.toLowerCase()));
        return shortcut.keys.length === pressed.size
          && keys.size === pressed.size
          && [...keys].every(key => pressed.has(key));
      });

      if (modifierShortcut) {
        // console.log('useShortcuts - Matched modifier shortcut:', modifierShortcut);
        const handler = handlerRef.current ? handlerRef.current[modifierShortcut.action] : null;
        if (handler) {
          // console.log('useShortcuts - Executing modifier handler for:', modifierShortcut.action);
          if (handler() !== false) event.preventDefault();
          return;
        }
      }

      // The sequences below are typed without modifiers: Ctrl+C is not a "c",
      // and Shift, held to select nodes, is no key of a sequence.
      if (event.ctrlKey || event.metaKey || event.altKey || event.key === 'Shift') return;

      // If no modifier combination matched, handle sequential shortcuts
      const isShortcutKey = currentShortcuts.some(shortcut =>
        shortcut.keys.some(key => key.toLowerCase() === event.key.toLowerCase())
      );

      if (isShortcutKey) {
        // Clear any existing timer
        if (sequenceTimer.current) {
          clearTimeout(sequenceTimer.current);
          sequenceTimer.current = null;
        }

        // Add the key to the sequence
        const newKeySequence = [...keySequence.current, event.key.toLowerCase()];

        // Check if the sequence matches any shortcut
        const matchedShortcut = currentShortcuts.find(shortcut =>
          shortcut.keys.length === newKeySequence.length &&
          shortcut.keys.every((key, index) =>
            key.toLowerCase() === newKeySequence[index]
          )
        );


        if (matchedShortcut) {
          // Execute the handler if it exists
          const handler = handlerRef.current ? handlerRef.current[matchedShortcut.action] : null;
          if (handler) {
            handler();
            // Clear the sequence after executing the handler
            keySequence.current = [];
            if (sequenceTimer.current) {
              clearTimeout(sequenceTimer.current);
              sequenceTimer.current = null;
            }
          }
        } else {
          // Update the sequence
          keySequence.current = newKeySequence;

          // Set a timer to clear the sequence after SEQUENCE_TIMEOUT
          sequenceTimer.current = setTimeout(() => {
            // console.log('useShortcuts - Sequence timeout, clearing');
            keySequence.current = [];
            sequenceTimer.current = null;
          }, SEQUENCE_TIMEOUT);
        }

        // Prevent default behavior for shortcut keys

        event.preventDefault();
      } else {
        // Clear the sequence if a non-shortcut key is pressed
        // console.log('useShortcuts - Non-shortcut key pressed, clearing sequence');
        keySequence.current = [];
        if (sequenceTimer.current) {
          clearTimeout(sequenceTimer.current);
          sequenceTimer.current = null;
        }
      }
    };

    window.addEventListener('keydown', handleKeyDown);
    // console.log(`useShortcuts - Event listener attached for instance ${currentInstanceId}`);

    return () => {
      // console.log(`useShortcuts - Cleaning up event listener for instance ${currentInstanceId}`);
      // The timer that ends a sequence keeps running: without it, a key typed
      // before this listener was replaced would stay in front of the next one.
      window.removeEventListener('keydown', handleKeyDown);
    };
  // Only disabled, shortcuts, and instanceId are needed as dependencies
  // handlers are accessed through handlerRef.current to avoid re-registering the event listener
  }, [disabled, shortcuts, instanceId]);

  // Add mount/unmount logging
  useEffect(() => {
    // console.log('useShortcuts - Hook mounted');
    return () => {
      // console.log('useShortcuts - Hook unmounted');
    };
  }, []);

  return { shortcuts };
};

export default useShortcuts;