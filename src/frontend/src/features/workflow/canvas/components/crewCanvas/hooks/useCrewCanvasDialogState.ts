import { useCallback, useMemo, useState } from 'react';

/** Open state of every dialog the crew canvas owns. */
export interface CrewCanvasDialogState {
  agentGeneration: boolean;
  taskGeneration: boolean;
  crewFlow: boolean;
  llm: boolean;
  maxRpm: boolean;
  tools: boolean;
  mcp: boolean;
}

export type CrewCanvasDialogKey = keyof CrewCanvasDialogState;

export type SetDialogOpen = (dialog: CrewCanvasDialogKey, open: boolean) => void;

const ALL_CLOSED: CrewCanvasDialogState = {
  agentGeneration: false,
  taskGeneration: false,
  crewFlow: false,
  llm: false,
  maxRpm: false,
  tools: false,
  mcp: false,
};

/**
 * Which crew-canvas dialog is open, plus stable per-dialog setters for the
 * handler hooks that take a `(open: boolean) => void`.
 */
export const useCrewCanvasDialogState = () => {
  const [dialogs, setDialogs] = useState<CrewCanvasDialogState>(ALL_CLOSED);

  const setDialogOpen = useCallback<SetDialogOpen>((dialog, open) => {
    setDialogs(prev => (prev[dialog] === open ? prev : { ...prev, [dialog]: open }));
  }, []);

  const setters = useMemo(() => ({
    setLLMOpen: (open: boolean) => setDialogOpen('llm', open),
    setMaxRPMOpen: (open: boolean) => setDialogOpen('maxRpm', open),
    setToolsOpen: (open: boolean) => setDialogOpen('tools', open),
  }), [setDialogOpen]);

  return { dialogs, setDialogOpen, ...setters };
};
