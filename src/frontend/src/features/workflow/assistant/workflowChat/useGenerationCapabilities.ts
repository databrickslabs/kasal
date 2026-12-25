import { useGroupStore } from '../../../../store/groups';
import { useBuilderCanvasStore } from '../../../../app/sessions/builderCanvasStore';
import { usePlanGenerationStore, planGenerationKey } from '../store/planGenerationStore';
import type { WorkflowChatProps } from '../types';

type BuilderMode = NonNullable<WorkflowChatProps['builderMode']>;

/**
 * The canvas this conversation generates into, the tools and MCP servers it
 * generates with, and its plan request in flight.
 */
export function useGenerationCapabilities(sessionId: string, builderMode: BuilderMode, selectedTools: string[]) {
  const groupId = useGroupStore(state => state.currentGroupId);
  const generationCanvas = useBuilderCanvasStore(state => state.canvases.find(canvas =>
    canvas.chatSessionId === sessionId && canvas.group_id === groupId));
  const isFlow = builderMode === 'flow';
  const hasCatalogCanvas = (isFlow ? generationCanvas?.flowNodes : generationCanvas?.nodes)
    ?.some(node => node.type === (isFlow ? 'crewNode' : 'agentNode'));
  const capabilities = generationCanvas?.executionConfig?.generationCapabilities?.[builderMode];
  const generationTools = capabilities?.tools ?? selectedTools;
  const selectedMcpServers = capabilities?.mcpServers ?? [];
  const updateCapabilities = (tools: string[], mcpServers: string[]) => {
    if (!generationCanvas) return;
    useBuilderCanvasStore.getState().updateCanvasExecutionConfig(generationCanvas.id, {
      generationCapabilities: { ...generationCanvas.executionConfig?.generationCapabilities, [builderMode]: { tools, mcpServers } },
    });
  };
  const generationKey = planGenerationKey(groupId, sessionId);
  const planRequest = usePlanGenerationStore(state => state.requests[generationKey]);
  const planActivity = usePlanGenerationStore(state => state.activityBySession[generationKey]);
  return { groupId, generationCanvas, hasCatalogCanvas, generationTools, selectedMcpServers, updateCapabilities, generationKey, planRequest, planActivity };
}

export type GenerationCapabilities = ReturnType<typeof useGenerationCapabilities>;
