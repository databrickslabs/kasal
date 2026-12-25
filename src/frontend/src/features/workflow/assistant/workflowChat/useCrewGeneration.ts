import { useCallback, useLayoutEffect, useMemo, useRef, useState, type Dispatch, type MutableRefObject, type RefObject, type SetStateAction } from 'react';
import type { Edge, Node } from 'reactflow';
import { useShallow } from 'zustand/react/shallow';
import type { DispatchResult } from '../../../../api/execution/DispatcherService';
import { useBuilderCanvasStore } from '../../../../app/sessions/builderCanvasStore';
import { useCrewGenerationSSE, type ToolConfigNeededData } from '../../../../hooks/global/useCrewGenerationSSE';
import { useWorkflowStore } from '../../../../store/workflow';
import type { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import { useGenerationTrace } from '../hooks/useGenerationTrace';
import type { PlanGeneration } from '../store/planGenerationStore';
import type { WorkflowChatProps } from '../types';
import { applyCrewDispatchResult } from '../utils/applyCrewDispatchResult';
import {
  createAgentGenerationHandler,
  createCrewGenerationHandler,
  createTaskGenerationHandler,
  type IndexNodeIdMap,
} from '../utils/nodeGenerationHandlers';
import type { SaveChatMessage, SetChatMessages } from './builderMessages';
import { createCrewSSEHandlers } from './crewSSEHandlers';
import { usePlanRequestSync, type PlanResultApplier } from './usePlanGeneration';

type SetJobId = Dispatch<SetStateAction<string | null>>;

export interface CrewGenerationOptions {
  builderMode: NonNullable<WorkflowChatProps['builderMode']>;
  providedChatSessionId?: string;
  sessionId: string;
  visibleSessionRef: MutableRefObject<string>;
  generationKey: string;
  planRequest?: PlanGeneration;
  selectedModel: string;
  nodes: Node[];
  onNodesGenerated?: (nodes: Node[], edges: Edge[]) => void;
  onExecuteCrew?: () => void;
  layoutManagerRef: MutableRefObject<CanvasLayoutManager>;
  inputRef: RefObject<HTMLInputElement>;
  setIsLoading: (isLoading: boolean) => void;
  setMessages: SetChatMessages;
  saveMessageToBackend: SaveChatMessage;
  setLastExecutionJobId: SetJobId;
  setExecutingJobId: SetJobId;
}

/** Detach the active tab from its saved crew before generated content
 * replaces the canvas. Without this, the next Save updates the OLD crew
 * record in place (overwriting its content, keeping its old name) instead
 * of opening the save dialog to create a new crew. */
function detachTabFromSavedCrew() {
  const { activeCanvasId, getCanvas, clearCanvasCrewInfo } = useBuilderCanvasStore.getState();
  if (!activeCanvasId) return;
  const tab = getCanvas(activeCanvasId);
  if (tab?.savedCrewId) {
    console.log(
      `[WorkflowChat] Detaching tab ${activeCanvasId} from saved crew ${tab.savedCrewId} (new crew generated)`
    );
    clearCanvasCrewInfo(activeCanvasId);
  }
}

/** Puts generated agents, tasks and crews on the canvas, with the model the plan was made with. */
function useNodeGenerationHandlers(options: CrewGenerationOptions) {
  const { setMessages, onNodesGenerated, layoutManagerRef, inputRef } = options;
  const { setNodes, setEdges } = useWorkflowStore(useShallow(s => ({ setNodes: s.setNodes, setEdges: s.setEdges })));
  const generationModel = options.planRequest?.model || options.selectedModel;
  const placement = { setNodes, onNodesGenerated, layoutManagerRef, inputRef };
  return {
    setNodes, setEdges, generationModel,
    handleAgentGenerated: createAgentGenerationHandler({ ...placement, setMessages, selectedModel: generationModel }),
    handleTaskGenerated: createTaskGenerationHandler({ ...placement, setEdges, setMessages }),
    handleCrewGenerated: createCrewGenerationHandler({
      ...placement, setEdges, selectedModel: generationModel,
      setLastExecutionJobId: options.setLastExecutionJobId, setExecutingJobId: options.setExecutingJobId,
    }),
  };
}

/** The progressive generation's refs, and its single progress message that each step appends to. */
function useGenerationProgress(setMessages: SetChatMessages) {
  const indexMapRef = useRef<IndexNodeIdMap | null>(null);
  const progressMsgIdRef = useRef<string | null>(null);
  const pendingGenieConfigsRef = useRef<ToolConfigNeededData[]>([]);

  /** Append a line to the single progress message instead of creating new ones. */
  const appendProgressLine = useCallback((line: string) => {
    const msgId = progressMsgIdRef.current;
    if (!msgId) return;
    setMessages((prev) =>
      prev.map((m) =>
        m.id === msgId ? { ...m, content: m.content + '\n' + line } : m
      )
    );
  }, [setMessages]);

  return { indexMapRef, progressMsgIdRef, pendingGenieConfigsRef, appendProgressLine };
}

/**
 * Crew generation for the conversation: the progressive SSE stream, the plan
 * request that survives a reload, and the trace of the design activity.
 */
export function useCrewGeneration(options: CrewGenerationOptions) {
  const { sessionId, visibleSessionRef, setMessages, saveMessageToBackend, setLastExecutionJobId, setExecutingJobId,
    setIsLoading, layoutManagerRef } = options;
  const nodeHandlers = useNodeGenerationHandlers(options);
  const { setNodes, setEdges, generationModel } = nodeHandlers;
  const [generationId, setGenerationId] = useState<string | null>(null);
  const { generationCompletedRef, generationTraceId: flowGenerationTraceId, setGenerationTraceId, beginGenerationTrace } = useGenerationTrace(setMessages, saveMessageToBackend);
  const generationTraceId = options.builderMode === 'crew' ? options.planRequest?.jobId || null : flowGenerationTraceId;
  const { indexMapRef, progressMsgIdRef, pendingGenieConfigsRef, appendProgressLine } = useGenerationProgress(setMessages);

  const sseHandlers = useMemo(() => createCrewSSEHandlers({
    sessionId, visibleSessionRef, generationId, generationTraceId, generationModel, setNodes, setEdges,
    setLastExecutionJobId, setExecutingJobId, setMessages, saveMessageToBackend, setGenerationId, setIsLoading,
    layoutManagerRef, generationCompletedRef, indexMapRef, progressMsgIdRef, pendingGenieConfigsRef,
    appendProgressLine, detachTabFromSavedCrew,
  }), [setNodes, setEdges, setLastExecutionJobId, setExecutingJobId, setMessages, generationModel, layoutManagerRef,
    appendProgressLine, generationTraceId, generationCompletedRef, generationId, sessionId, saveMessageToBackend,
    visibleSessionRef, setIsLoading, indexMapRef, progressMsgIdRef, pendingGenieConfigsRef]);

  useCrewGenerationSSE(generationId, sseHandlers);

  const applyPlanResult: PlanResultApplier = useRef<(result: DispatchResult) => Promise<void>>(async () => {});
  applyPlanResult.current = result => applyCrewDispatchResult(result, {
    generationCompletedRef, detachTabFromSavedCrew, handleCrewGenerated: nodeHandlers.handleCrewGenerated,
    handleAgentGenerated: nodeHandlers.handleAgentGenerated, handleTaskGenerated: nodeHandlers.handleTaskGenerated,
    setMessages, saveMessageToBackend, setGenerationId, inputRef: options.inputRef, onExecuteCrew: options.onExecuteCrew,
    nodes: options.nodes, jobId: options.planRequest?.jobId,
  });
  useLayoutEffect(() => {
    generationCompletedRef.current = false;
    indexMapRef.current = null;
    progressMsgIdRef.current = null;
    pendingGenieConfigsRef.current = [];
    setGenerationId(null);
    setGenerationTraceId(null);
  }, [sessionId, generationCompletedRef, setGenerationTraceId, indexMapRef, progressMsgIdRef, pendingGenieConfigsRef]);
  usePlanRequestSync({ ...options, setGenerationId, applyPlanResult });

  return { generationTraceId, beginGenerationTrace, setGenerationTraceId };
}

export type CrewGeneration = ReturnType<typeof useCrewGeneration>;
