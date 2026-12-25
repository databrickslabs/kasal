import { Box, CircularProgress, IconButton, Tooltip } from '@mui/material';
import ArrowUpwardIcon from '@mui/icons-material/ArrowUpward';
import { Sparkles } from 'lucide-react';
import type { Node } from 'reactflow';
import { KnowledgeFileUpload } from '../KnowledgeFileUpload';
import ChatInputPlusMenu from '../components/ChatInputPlusMenu';
import { composerToolbarSx, improveButtonSx, sendButtonSx } from './composerStyles';
import type { WorkflowChatModel } from './workflowChatModel';

interface ChatProps { chat: WorkflowChatModel }

const hasNodeType = (nodes: Node[], type: string) => nodes.some(n => n.type === type);

// Pass only agents that are currently on the canvas
const agentsOnCanvas = (nodes: Node[]) => nodes
  .filter(node => node.type === 'agentNode')
  .map(node => ({
    ...node.data,
    id: node.data.agentId || node.data.id  // Ensure we have an ID
  }));

/** Knowledge File Upload — trigger hidden (the "+" owns it), chips still rendered here. */
function ComposerKnowledgeUpload({ chat }: ChatProps) {
  const { nodes } = chat.props;
  return (
    <KnowledgeFileUpload
      ref={chat.knowledgeUploadRef}
      hideTrigger
      executionId={chat.session.sessionId || 'default'}
      groupId={localStorage.getItem('groupId') || 'default'}
      hasAgents={hasNodeType(nodes, 'agentNode')}
      hasTasks={hasNodeType(nodes, 'taskNode')}
      // No Databricks-config gate: uploads embed into the
      // LOCAL knowledge store (SQLite, or Lakebase pgvector when
      // deployed) and the search reads the same table, so a
      // memory backend and a knowledge volume are not needed —
      // Chat mode calls this endpoint with no gate at all. The
      // agent/task conditions stay because the canvas WIRES the
      // uploaded file into an agent's knowledge sources and a
      // task's tool config; with neither there is nothing to
      // attach it to.
      disabled={
        chat.composer.isLoading ||
        !!chat.executingJobId ||
        !hasNodeType(nodes, 'agentNode') ||
        !hasNodeType(nodes, 'taskNode')
      }
      onFilesUploaded={(files) => {
        console.log('Knowledge files uploaded:', files);
      }}
      // Bound to this canvas; they read it as each file lands.
      {...chat.knowledgeUploadWiring}
      availableAgents={agentsOnCanvas(nodes)}
      compact={true}
    />
  );
}

function ImprovePromptButton({ chat }: ChatProps) {
  return (
    <Tooltip title="Improve this prompt with AI"><span>
      <IconButton aria-label="Improve prompt" disabled={!chat.actions.canImprove} onClick={chat.actions.handleImprovePrompt} sx={improveButtonSx}>
        {chat.composer.isImproving ? <CircularProgress size={14} color="inherit" /> : <Sparkles size={16} strokeWidth={1.7} />}
      </IconButton>
    </span></Tooltip>
  );
}

function ComposerPlusMenu({ chat }: ChatProps) {
  const { capabilities, props, modelOptions } = chat;
  const { generationTools, selectedMcpServers, updateCapabilities } = capabilities;
  const hasAgents = hasNodeType(props.nodes, 'agentNode');
  return (
    <ChatInputPlusMenu
      key={`${capabilities.groupId}:${chat.session.sessionId}:${props.builderMode}`}
      selectedTools={generationTools}
      selectedMcpServers={selectedMcpServers}
      onToolsChange={tools => updateCapabilities(tools, selectedMcpServers)}
      onMcpServersChange={servers => updateCapabilities(generationTools, servers)}
      onAddFiles={() => chat.knowledgeUploadRef.current?.open()}
      models={modelOptions.models}
      selectedModel={props.selectedModel}
      onModelChange={props.setSelectedModel}
      modelLabels={modelOptions.modelLabels}
      loadingModels={modelOptions.isLoadingModels}
      disabled={chat.composer.isLoading || !!chat.executingJobId}
      attachDisabled={!hasAgents || !hasNodeType(props.nodes, 'taskNode')}
      attachDisabledReason={
        !hasAgents
          ? 'Add at least one agent to the canvas before attaching files'
          : 'Add at least one task to the canvas before attaching files'
      }
    />
  );
}

/** Send beside the settings menu */
function SendButton({ chat }: ChatProps) {
  const { executingJobId, composer, colors } = chat;
  return (
    <IconButton
      aria-label="Send message"
      title={executingJobId ? 'Execution running — use Stop on the canvas' : 'Send message'}
      onClick={chat.actions.handleSendMessage}
      disabled={!!executingJobId || chat.actions.isActionDisabled}
      size="small"
      sx={sendButtonSx(chat.dark, colors)}
    >
      {composer.isLoading && !executingJobId ? (
        <CircularProgress size={14} sx={{ color: 'inherit' }} />
      ) : (
        <ArrowUpwardIcon sx={{ fontSize: 18 }} />
      )}
    </IconButton>
  );
}

/**
 * The composer's "+" — the ADD-FILES action plus the run settings that used
 * to sit in the left sidebar. The attachment CHIPS stay beside it, rendered by
 * the uploader itself: an attached file is state that goes out with the next
 * message, so hiding it behind a menu is how people re-upload a file they
 * already attached.
 */
export function ComposerToolbar({ chat }: ChatProps) {
  return (
    <Box sx={composerToolbarSx(chat.colors)}>
      <Box sx={{ display: 'flex', alignItems: 'center' }}>
        <ComposerKnowledgeUpload chat={chat} />
      </Box>
      <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5, ml: 'auto' }}>
        <ImprovePromptButton chat={chat} />
        <ComposerPlusMenu chat={chat} />
        <SendButton chat={chat} />
      </Box>
    </Box>
  );
}
