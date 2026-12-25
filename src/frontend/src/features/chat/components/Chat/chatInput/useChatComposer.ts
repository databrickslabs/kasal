import { useCallback, useRef, type RefObject } from 'react';
import { resolveSubmitButton } from './submitButtonState';
import type { ChatInputProps } from './types';
import { useAttachments, useFileDrop } from './useAttachments';
import { useImprovePrompt, useStopExecution } from './useComposerActions';
import { useComposerInput } from './useComposerInput';

interface ToolbarOptions {
  props: ChatInputProps;
  input: ReturnType<typeof useComposerInput>;
  attachments: ReturnType<typeof useAttachments>;
  inputRef: RefObject<HTMLTextAreaElement>;
  fileInputRef: RefObject<HTMLInputElement>;
  focusInput: () => void;
}

/** The bottom row's three controls: sparkle (prompt rewrite), the "+" menu and submit. */
function useComposerToolbar({ props, input, attachments, inputRef, fileInputRef, focusInput }: ToolbarOptions) {
  const { disabled = false, memoryEnabled = false, menuPlacement = 'up' } = props;
  const improve = useImprovePrompt({
    value: input.value, valueRef: input.valueRef, setValue: input.setValue,
    selectedModel: props.selectedModel, disabled, inputRef,
  });
  const { isStopping, stop } = useStopExecution(props.onStopExecution);
  const stopMode = Boolean(props.isExecuting) && Boolean(props.onStopExecution);
  const submitState = resolveSubmitButton({
    value: input.value, pendingRunLabel: props.pendingRunLabel, stopMode, isStopping,
    isExecuting: props.isExecuting ?? false, isGenerating: props.isGenerating ?? false,
    disabled, isUploading: attachments.isUploading, sending: props.sending ?? false,
  });
  const menu = {
    disabled, menuPlacement,
    // Entrance animation for the pop-up menus, matching the open direction. The
    // menus are positioned with `position: fixed` (see useAnchoredFixedStyle) so
    // they escape the chat's overflow-hidden containers; this class only drives
    // the slide-in motion, not the placement.
    menuAnimClass: menuPlacement === 'down' ? 'animate-slide-down' : 'animate-slide-up',
    onPicked: focusInput,
    models: props.models, selectedModel: props.selectedModel, onModelChange: props.onModelChange,
    // Memory mode is a single binary toggle: workspace (semantic memory on) vs
    // session (semantic memory off — recall comes only from this chat's history).
    memoryEnabled,
    onToggleMemory: () => { props.onMemoryEnabledChange?.(!memoryEnabled); focusInput(); },
    attachmentCount: attachments.items.length,
    onAttachFiles: () => fileInputRef.current?.click(),
  };
  const submit = {
    state: submitState,
    actions: { stop: () => void stop(), run: props.onRunPending, send: input.send },
  };
  return { improve, menu, submit };
}

/** Everything the chat composer renders from: its text, commands, attachments and toolbar. */
export function useChatComposer(props: ChatInputProps) {
  const inputRef = useRef<HTMLTextAreaElement>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const focusInput = useCallback(() => inputRef.current?.focus(), []);
  const attachments = useAttachments(props.sessionId);
  const drop = useFileDrop(attachments.addFiles);
  const input = useComposerInput(props, inputRef, attachments);
  const toolbar = useComposerToolbar({ props, input, attachments, inputRef, fileInputRef, focusInput });
  return { inputRef, fileInputRef, focusInput, attachments, drop, input, toolbar };
}
