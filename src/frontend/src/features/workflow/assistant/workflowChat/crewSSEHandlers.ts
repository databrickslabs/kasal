import type { Dispatch, MutableRefObject, SetStateAction } from 'react';
import type { Edge, Node } from 'reactflow';
import type {
  AgentDetailData,
  CrewGenerationSSEHandlers,
  GenerationFailedData,
  PlanReadyData,
  TaskDetailData,
  ToolConfigNeededData,
} from '../../../../hooks/global/useCrewGenerationSSE';
import type { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import { useChatMessagesStore } from '../store/chatMessagesStore';
import {
  addDependencyEdges,
  createCrewSkeletonHandler,
  markNodeError,
  updateAgentNodeDetail,
  updateTaskNodeDetail,
  type IndexNodeIdMap,
} from '../utils/nodeGenerationHandlers';
import type { SaveChatMessage, SetChatMessages } from './builderMessages';

type SetJobId = Dispatch<SetStateAction<string | null>>;

/** Where a progressive generation is: its node ids, progress message and pending Genie configs. */
export interface GenerationProgressRefs {
  indexMapRef: MutableRefObject<IndexNodeIdMap | null>;
  progressMsgIdRef: MutableRefObject<string | null>;
  pendingGenieConfigsRef: MutableRefObject<ToolConfigNeededData[]>;
}

export interface CrewSSEContext extends GenerationProgressRefs {
  sessionId: string;
  visibleSessionRef: MutableRefObject<string>;
  generationId: string | null;
  generationTraceId: string | null;
  generationModel: string;
  setNodes: Dispatch<SetStateAction<Node[]>>;
  setEdges: Dispatch<SetStateAction<Edge[]>>;
  setLastExecutionJobId: SetJobId;
  setExecutingJobId: SetJobId;
  setMessages: SetChatMessages;
  saveMessageToBackend: SaveChatMessage;
  setGenerationId: (generationId: string | null) => void;
  setIsLoading: (isLoading: boolean) => void;
  layoutManagerRef: MutableRefObject<CanvasLayoutManager>;
  generationCompletedRef: MutableRefObject<boolean>;
  appendProgressLine: (line: string) => void;
  detachTabFromSavedCrew: () => void;
}

const counted = (count: number, noun: string) => `${count} ${noun}${count === 1 ? '' : 's'}`;

export function crewPlanSummary(plan: PlanReadyData): string {
  const processLabel = plan.process_type === 'parallel' ? 'parallel' : 'sequential';
  const complexityLabel = plan.complexity || 'standard';
  return `**Crew Plan** — ${complexityLabel} ${processLabel} · ${counted(plan.agents.length, 'agent')} · ${counted(plan.tasks.length, 'task')}`;
}

export function agentProgressLine(data: AgentDetailData): string {
  const name = (data.agent.name as string) || `Agent ${data.index + 1}`;
  const role = (data.agent.role as string) || '';
  const goal = (data.agent.goal as string) || '';
  const toolCount = Array.isArray(data.agent.tools) ? data.agent.tools.length : 0;
  const toolsLabel = toolCount > 0 ? ` · ${toolCount} tool${toolCount > 1 ? 's' : ''}` : '';
  return `\n**${name}** — ${role}${toolsLabel}\n\n${goal}`;
}

export function taskProgressLine(data: TaskDetailData): string {
  const name = (data.task.name as string) || `Task ${data.index + 1}`;
  const desc = (data.task.description as string) || '';
  const shortDesc = desc.length > 120 ? desc.substring(0, 120) + '...' : desc;
  return `\n${data.index + 1}. **${name}**\n\n   ${shortDesc}`;
}

function showCrewPlan(ctx: CrewSSEContext, plan: PlanReadyData) {
  // The generated crew REPLACES the canvas content. Detach the tab from
  // any previously loaded crew, otherwise the next Save silently
  // overwrites that crew (content AND keeps its old name) instead of
  // creating a new one.
  ctx.detachTabFromSavedCrew();
  const buildSkeleton = createCrewSkeletonHandler(
    ctx.setNodes, ctx.setEdges, ctx.setLastExecutionJobId, ctx.setExecutingJobId, ctx.layoutManagerRef
  );
  ctx.indexMapRef.current = buildSkeleton(plan);
  ctx.pendingGenieConfigsRef.current = [];

  const msgId = `msg-progress-${ctx.generationId}`;
  ctx.progressMsgIdRef.current = msgId;
  ctx.setMessages((prev) => [
    ...prev.filter(message => message.id !== msgId),
    {
      id: msgId,
      type: 'assistant' as const,
      content: crewPlanSummary(plan),
      metadata: { catalogName: plan.tasks[0]?.name || plan.agents[0]?.name },
      timestamp: new Date(),
    },
  ]);
}

/** Shows the GenieTool config prompt if any tasks need it; returns whether it did. */
function promptPendingGenieConfigs(ctx: CrewSSEContext): boolean {
  const hasPendingConfigs = ctx.pendingGenieConfigsRef.current.length > 0;
  if (hasPendingConfigs) {
    const configMsgId = `msg-genie-config-${Date.now()}`;
    const configsSnapshot = [...ctx.pendingGenieConfigsRef.current];
    ctx.pendingGenieConfigsRef.current = [];
    ctx.setMessages((prev) => [
      ...prev,
      {
        id: configMsgId,
        type: 'assistant' as const,
        content: '',
        timestamp: new Date(),
        metadata: { type: 'genie_config_needed', configs: configsSnapshot },
      },
    ]);
  }
  return hasPendingConfigs;
}

function completeGeneration(ctx: CrewSSEContext) {
  ctx.generationCompletedRef.current = true;
  ctx.setGenerationId(null);
  if (!ctx.generationTraceId) ctx.setIsLoading(false);
  ctx.indexMapRef.current = null;

  // Append success line BEFORE clearing the ref so it still finds the message
  ctx.appendProgressLine('\n✓ Crew generated successfully');
  const completedPlanId = ctx.progressMsgIdRef.current;
  ctx.setMessages(prev => prev.map(message => message.id === completedPlanId ? { ...message, metadata: { ...message.metadata, catalogKind: 'crew' } } : message));
  const completedPlan = useChatMessagesStore.getState().messagesBySession[ctx.sessionId]?.find(message => message.id === completedPlanId);
  if (completedPlan) void ctx.saveMessageToBackend(completedPlan);
  ctx.progressMsgIdRef.current = null;

  // Signal the Play button to pulse
  window.dispatchEvent(new CustomEvent('crew-ready'));

  const hasPendingConfigs = promptPendingGenieConfigs(ctx);

  // Fit view to show all generated nodes.
  // Use a longer delay when genie config prompts are shown so the
  // user isn't disoriented by a viewport jump while reading the prompt.
  setTimeout(() => {
    window.dispatchEvent(new Event('fitViewToNodesInternal'));
  }, hasPendingConfigs ? 100 : 300);
}

function failGeneration(ctx: CrewSSEContext, data: GenerationFailedData) {
  ctx.setGenerationId(null);
  ctx.setIsLoading(false);
  ctx.indexMapRef.current = null;
  ctx.progressMsgIdRef.current = null;
  ctx.pendingGenieConfigsRef.current = [];
  ctx.setMessages((prev) => [
    ...prev,
    {
      id: `msg-fail-${Date.now()}`,
      type: 'assistant' as const,
      content: `Crew generation failed: ${data.error}`,
      timestamp: new Date(),
    },
  ]);
}

/**
 * Progressive crew generation over SSE: builds the canvas skeleton from the
 * plan, fills each node in as its detail arrives and narrates it in a single
 * progress message. Events for a conversation no longer on screen are ignored.
 */
export function createCrewSSEHandlers(ctx: CrewSSEContext): CrewGenerationSSEHandlers {
  const onScreen = () => ctx.visibleSessionRef.current === ctx.sessionId;
  return {
    onPlanReady: (plan) => { if (onScreen()) showCrewPlan(ctx, plan); },
    onAgentDetail: (data) => {
      if (!onScreen()) return;
      if (ctx.indexMapRef.current) {
        updateAgentNodeDetail(ctx.setNodes, ctx.setEdges, ctx.indexMapRef.current, ctx.generationModel)(data);
      }
      ctx.appendProgressLine(agentProgressLine(data));
    },
    onTaskDetail: (data) => {
      if (!onScreen()) return;
      if (ctx.indexMapRef.current) {
        updateTaskNodeDetail(ctx.setNodes, ctx.setEdges, ctx.indexMapRef.current)(data);
      }
      ctx.appendProgressLine(taskProgressLine(data));
    },
    onEntityError: (data) => {
      if (!onScreen()) return;
      if (ctx.indexMapRef.current) {
        markNodeError(ctx.setNodes, ctx.indexMapRef.current)(data);
      }
      ctx.appendProgressLine(`  ⚠ Failed to generate ${data.entity_type} "${data.name}"`);
    },
    onDependenciesResolved: (data) => { if (onScreen()) addDependencyEdges(ctx.setNodes, ctx.setEdges)(data); },
    onToolConfigNeeded: (data) => {
      if (onScreen()) ctx.pendingGenieConfigsRef.current = [...ctx.pendingGenieConfigsRef.current, data];
    },
    onComplete: () => { if (onScreen()) completeGeneration(ctx); },
    onFailed: (data) => { if (onScreen()) failGeneration(ctx, data); },
  };
}
