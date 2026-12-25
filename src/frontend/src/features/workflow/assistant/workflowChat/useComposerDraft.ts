import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import type { WorkflowChatProps } from '../types';

type BuilderMode = NonNullable<WorkflowChatProps['builderMode']>;
type ChatLayout = NonNullable<WorkflowChatProps['layout']>;

/**
 * The composer's draft, busy flag and command history for one conversation.
 *
 * A canvas keeps each conversation's unsent draft, and switching conversation
 * (or builder mode) cancels the flow request and any prompt rewrite in flight.
 */
export function useComposerDraft(sessionKey: string | undefined, builderMode: BuilderMode, layout: ChatLayout) {
  const flowRequest = useRef<AbortController | null>(null);
  const [isLoading, setIsLoading] = useState(false);
  useEffect(() => {
    setIsLoading(false);
    return () => { flowRequest.current?.abort(); };
  }, [sessionKey, builderMode]);
  const [inputValue, setInputValue] = useState('');
  const [isImproving, setIsImproving] = useState(false);
  const improveRequest = useRef(0);
  useLayoutEffect(() => {
    setIsImproving(false);
    return () => { improveRequest.current += 1; };
  }, [sessionKey]);
  const drafts = useRef(new Map<string, string>());
  const draftSession = useRef(sessionKey);
  const currentDraft = useRef(inputValue);
  currentDraft.current = inputValue;
  useLayoutEffect(() => {
    if (layout !== 'canvas' || sessionKey === draftSession.current) return;
    if (draftSession.current) drafts.current.set(draftSession.current, currentDraft.current);
    draftSession.current = sessionKey;
    setInputValue(sessionKey ? drafts.current.get(sessionKey) || '' : '');
  }, [sessionKey, layout]);
  const [commandHistory, setCommandHistory] = useState<string[]>([]);
  const [historyIndex, setHistoryIndex] = useState(-1);
  const inputRef = useRef<HTMLInputElement>(null);
  return {
    flowRequest, isLoading, setIsLoading, inputValue, setInputValue, isImproving, setIsImproving,
    improveRequest, currentDraft, commandHistory, setCommandHistory, historyIndex, setHistoryIndex, inputRef,
  };
}

export type ComposerDraft = ReturnType<typeof useComposerDraft>;
