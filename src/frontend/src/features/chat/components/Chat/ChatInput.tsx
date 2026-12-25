import React from 'react';
import SharedWorkspaceNotice from './SharedWorkspaceNotice';
import TrifectaNotice from './TrifectaNotice';
import AttachmentChips from './chatInput/AttachmentChips';
import { ComposerShell, ComposerTextarea } from './chatInput/ComposerShell';
import { HeldConversationRow, SendingStatus } from './chatInput/ComposerStatus';
import { ComposerToolbar } from './chatInput/ComposerToolbar';
import SlashCommandMenu from './chatInput/SlashCommandMenu';
import type { ChatInputProps } from './chatInput/types';
import { useChatComposer } from './chatInput/useChatComposer';

export type { SendMeta } from './chatInput/types';

/**
 * The chat composer: the textarea with slash commands and history, pending
 * attachments, and the toolbar (prompt rewrite, the "+" menu, Send / Stop /
 * Run). The behaviour lives in ./chatInput; this is the layout.
 */
const ChatInput: React.FC<ChatInputProps> = (props) => {
  const { inputRef, fileInputRef, focusInput, attachments, drop, input, toolbar } = useChatComposer(props);
  const { commands, placeholder } = input;
  return (
    <div data-tour="chat-composer" className="relative px-4 pb-5 pt-2">
      {commands.open && (
        <SlashCommandMenu
          commands={commands.commands}
          selectedIndex={commands.selectedIndex}
          onSelect={input.selectCommand}
          onHighlight={commands.setSelectedIndex}
        />
      )}
      {/* Hidden file input driving the attach button + drag-drop */}
      <input
        ref={fileInputRef}
        type="file"
        multiple
        className="hidden"
        onChange={attachments.onFilesSelected}
        data-testid="chat-file-input"
        aria-hidden="true"
      />
      {/* Shown once per shared (team) workspace: runs/results/memory here are
          visible to all members. */}
      <SharedWorkspaceNotice />
      {/* Lethal-trifecta heads-up — inline, non-blocking: the picked MCP servers /
          Agent Bricks endpoints combine an internal data source with a channel
          that could reach the internet or untrusted content. */}
      <TrifectaNotice />
      <ComposerShell drop={drop}>
        <HeldConversationRow onLeft={focusInput} />
        <ComposerTextarea
          inputRef={inputRef}
          value={input.value}
          placeholder={placeholder.placeholder}
          disabled={props.disabled ?? false}
          onChange={input.onChange}
          onKeyDown={input.onKeyDown}
          onFocus={placeholder.onFocus}
          onBlur={placeholder.onBlur}
          onPasteImages={attachments.addFiles}
        />
        {props.sending && <SendingStatus hasDraft={Boolean(input.value.trim())} onCancel={props.onCancelSending} />}
        <AttachmentChips attachments={attachments.items} onRemove={attachments.remove} />
        <ComposerToolbar {...toolbar} />
      </ComposerShell>
    </div>
  );
};

export default ChatInput;
