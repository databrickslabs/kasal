import { useEffect, useState } from 'react';
import { ToolService } from '../../../../../../api/tools/ToolService';
import { Tool as ToolType } from '../../../../../../types/workflow/agent';

type EnabledTool = Awaited<ReturnType<typeof ToolService.listEnabledTools>>[number];

const toToolType = (tool: EnabledTool): ToolType => ({
  id: tool.id.toString(),
  title: tool.title,
  description: tool.description,
  icon: tool.icon || '',
  enabled: tool.enabled,
});

/** The enabled tools, loaded once on mount, for the agent generation dialog. */
export const useEnabledTools = (): ToolType[] => {
  const [tools, setTools] = useState<ToolType[]>([]);
  useEffect(() => {
    const load = async () => {
      try {
        const toolsList = await ToolService.listEnabledTools();
        setTools(toolsList.map(toToolType));
      } catch (error) {
        console.warn('Error fetching tools:', error);
      }
    };
    load();
  }, []);
  return tools;
};
