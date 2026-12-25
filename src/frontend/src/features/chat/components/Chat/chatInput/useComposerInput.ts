import type { KeyboardEvent, RefObject } from 'react';
import { useExecutionStore } from '../../../store/executionStore';
import { handleCommandMenuKey, historyStep } from './composerKeys';
import { buildSendMeta } from './sendMeta';
import type { ChatInputProps } from './types';
import type { useAttachments } from './useAttachments';
import { useCommandHistory, useSlashCommands } from './useComposerCommands';
import { useDraftValue, useLandingPlaceholder, usePrefill } from './useComposerText';

type Attachments = ReturnType<typeof useAttachments>;

interface ComposerSendOptions {
  value: string;
  setValue: (next: string) => void;
  props: ChatInputProps;
  attachments: Attachments;
  recordHistory: (entry: string) => void;
  closeCommands: () => void;
  inputRef: RefObject<HTMLTextAreaElement>;
}

/** Sending the typed message, and inserting (or running) a picked slash command. */
function useComposerSend({ value, setValue, props, attachments, recordHistory, closeCommands, inputRef }: ComposerSendOptions) {
  const { onSend, disabled = false, sending = false } = props;
  const send = () => {
    const trimmed = value.trim();
    // While `sending`, the text stays in the composer (see the status line).
    if (!trimmed || disabled || attachments.isUploading || sending) return;
    recordHistory(trimmed);
    const meta = buildSendMeta({
      isSlash: trimmed.startsWith('/'),
      documents: attachments.documents,
      images: attachments.images,
      mcpServers: useExecutionStore.getState().selectedMcpServers,
    });
    if (Object.keys(meta).length) onSend(trimmed, meta);
    else onSend(trimmed);
    // A document stays for follow-ups (the knowledge search keeps its scope);
    // an image belongs to the message it was attached to. Left in place it
    // rode along with every later question — a relic nobody re-attached.
    if (meta.images) attachments.dropImages();
    setValue('');
    closeCommands();
    // Reset the auto-grown height after sending; the textarea is mounted.
    const el = inputRef.current as HTMLTextAreaElement;
    el.style.height = 'auto';
    el.focus({ preventScroll: true });
  };
  const selectCommand = (command: string) => {
    setValue(command);
    closeCommands();
    inputRef.current?.focus();
    // A command that takes an argument stays in the box; the rest run now.
    if (!command.endsWith(' ')) {
      onSend(command);
      setValue('');
    }
  };
  return { send, selectCommand };
}

/** The composer's text, slash commands, history and keyboard, wired together. */
export function useComposerInput(props: ChatInputProps, inputRef: RefObject<HTMLTextAreaElement>, attachments: Attachments) {
  const { value, setValue, valueRef } = useDraftValue(props.draftRef, props.draftVersion);
  const history = useCommandHistory();
  const commands = useSlashCommands(value);
  const placeholder = useLandingPlaceholder(props.isLanding ?? false, value);
  usePrefill(props.prefill, setValue, history.leave, inputRef);
  const closeCommands = () => commands.setOpen(false);
  const { send, selectCommand } = useComposerSend({
    value, setValue, props, attachments, recordHistory: history.record, closeCommands, inputRef,
  });

  const onKeyDown = (e: KeyboardEvent) => {
    if (props.disabled) return;
    const menu = {
      count: commands.commands.length,
      setSelectedIndex: commands.setSelectedIndex,
      // While the list is open, at least one command matches.
      selectHighlighted: () => selectCommand(commands.commands[commands.selectedIndex].command),
      close: closeCommands,
    };
    if (commands.open && handleCommandMenuKey(e, menu)) return;
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      send();
      return;
    }
    const step = historyStep(e.key, value, history.entries, history.index);
    if (!step) return;
    e.preventDefault();
    history.setIndex(step.index);
    setValue(step.value);
  };
  const onChange = (next: string) => {
    setValue(next);
    history.leave();
  };
  return { value, setValue, valueRef, placeholder, commands, send, selectCommand, onKeyDown, onChange };
}
