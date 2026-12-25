import { useRef, useState, type MutableRefObject, type RefObject } from 'react';
import { improveChatPrompt } from '../../../api/prompt';
import { concreteModel } from '../../../utils/autoModel';
import { growAndPlaceCaret } from './composerConfig';

interface ImprovePromptOptions {
  value: string;
  /** The latest text, read when the rewrite returns. */
  valueRef: MutableRefObject<string>;
  setValue: (next: string) => void;
  selectedModel: string;
  disabled: boolean;
  inputRef: RefObject<HTMLTextAreaElement>;
}

/**
 * On-demand prompt improvement (the sparkle button) — rewrites the typed
 * request in place; nothing is sent until the user hits Send, so the rewrite
 * stays editable/discardable. Slash commands are literal and never rewritten.
 */
export function useImprovePrompt({ value, valueRef, setValue, selectedModel, disabled, inputRef }: ImprovePromptOptions) {
  const [isImproving, setIsImproving] = useState(false);
  const trimmed = value.trim();
  const canImprove = Boolean(trimmed) && !trimmed.startsWith('/') && !disabled && !isImproving;

  const improve = async () => {
    if (!canImprove) return;
    setIsImproving(true);
    const asked = valueRef.current;
    try {
      const improved = await improveChatPrompt(trimmed, concreteModel(selectedModel));
      // Only apply if the user hasn't kept typing while the rewrite ran: the
      // textarea stays editable, and what they typed meanwhile is theirs.
      const el = inputRef.current;
      if (improved && el && valueRef.current === asked) {
        setValue(improved);
        growAndPlaceCaret(el);
      }
    } finally {
      setIsImproving(false);
    }
  };
  return { isImproving, canImprove, improve };
}

/** Stop the running execution, once: repeat clicks while it is stopping do nothing. */
export function useStopExecution(onStopExecution?: () => void | Promise<void>) {
  const [isStopping, setIsStopping] = useState(false);
  const stopPending = useRef(false);
  const stop = async () => {
    if (!onStopExecution || stopPending.current) return;
    stopPending.current = true;
    setIsStopping(true);
    try { await onStopExecution(); }
    finally { stopPending.current = false; setIsStopping(false); }
  };
  return { isStopping, stop };
}
