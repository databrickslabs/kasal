import { Box, Paper, TextField } from '@mui/material';
import SlashCommandMenu from '../components/SlashCommandMenu';
import { ComposerToolbar } from './ComposerToolbar';
import { composerInputSx, composerPaperSx, composerShellSx } from './composerStyles';
import type { WorkflowChatModel } from './workflowChatModel';

interface ChatProps { chat: WorkflowChatModel }

function composerPlaceholder(executingJobId: string | null, builderMode: WorkflowChatModel['props']['builderMode']): string {
  if (executingJobId) return 'Execution in progress...';
  return builderMode === 'flow' ? 'Describe a flow using your available crews...' : 'Describe what you want to create...';
}

function ComposerInput({ chat }: ChatProps) {
  const { composer, executingJobId } = chat;
  return (
    <TextField
      inputRef={composer.inputRef}
      fullWidth
      variant="standard"
      placeholder={composerPlaceholder(executingJobId, chat.props.builderMode)}
      value={composer.inputValue}
      onChange={(e) => chat.slash.handleInputChange(e.target.value)}
      onKeyDown={(e) => {
        chat.actions.handleKeyPress(e);
        e.stopPropagation();
      }}
      disabled={composer.isLoading || !!executingJobId}
      multiline
      minRows={2}
      maxRows={6}
      size="small"
      sx={composerInputSx(chat.colors)}
      InputProps={{ disableUnderline: true }}
      inputProps={{ 'aria-label': 'Message Kasal' }}
    />
  );
}

/** The message composer: slash-command menu, input and toolbar. */
export function BuilderComposer({ chat }: ChatProps) {
  const { slash } = chat;
  const canvas = chat.props.layout === 'canvas';
  return (
    <Box sx={composerShellSx(canvas, chat.showSessionList && !canvas, chat.messages.length > 0)}>
      <Paper
        elevation={0}
        data-testid="builder-composer"
        sx={composerPaperSx(chat.dark, chat.colors)}
      >
        {slash.showSlashMenu && (
          <SlashCommandMenu
            commands={slash.slashFilteredCommands}
            selectedIndex={slash.slashMenuIndex}
            onSelect={slash.handleSlashSelect}
          />
        )}
        <ComposerInput chat={chat} />
        <ComposerToolbar chat={chat} />
      </Paper>
    </Box>
  );
}
