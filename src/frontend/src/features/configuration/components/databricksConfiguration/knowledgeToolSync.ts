import { ToolService } from '../../../../api/tools/ToolService';
import { DATABRICKS_KNOWLEDGE_SEARCH_TOOL_ID } from './databricksConfigModel';

/**
 * Turn DatabricksKnowledgeSearchTool on or off to match the configuration.
 * `wanted` is asked only when the tool exists; the tool is toggled only when
 * its state differs, and `describe` names the change in the log.
 */
export async function syncKnowledgeSearchTool(
  wanted: () => Promise<unknown> | unknown,
  describe: (enabled: unknown) => string,
): Promise<void> {
  const tools = await ToolService.listTools();
  const knowledgeTool = tools.find(t => t.id === DATABRICKS_KNOWLEDGE_SEARCH_TOOL_ID);
  if (!knowledgeTool) return;

  const shouldBeEnabled = await wanted();
  // Only toggle if state doesn't match
  if (knowledgeTool.enabled !== shouldBeEnabled) {
    await ToolService.toggleToolEnabled(DATABRICKS_KNOWLEDGE_SEARCH_TOOL_ID);
    console.log(describe(shouldBeEnabled));
  }
}
