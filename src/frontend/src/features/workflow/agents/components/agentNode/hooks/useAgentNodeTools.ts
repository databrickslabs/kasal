import { useEffect, useState } from 'react';
import { ToolService } from '../../../../../../api/tools/ToolService';
import { Tool } from '../../../../../../types/workflow/agent';

/** The enabled tools the agent form offers, loaded once on mount. */
export const useAgentNodeTools = (): Tool[] => {
  const [tools, setTools] = useState<Tool[]>([]);
  useEffect(() => {
    const loadTools = async () => {
      try {
        const toolsList = await ToolService.listEnabledTools();
        setTools(toolsList.map(tool => ({
          ...tool,
          id: String(tool.id)
        })));
      } catch (error) {
        console.error('Error loading tools:', error);
      }
    };
    loadTools();
  }, []);
  return tools;
};
