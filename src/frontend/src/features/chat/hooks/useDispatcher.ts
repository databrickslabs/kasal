import { useCallback, useEffect, useMemo, useRef } from 'react';
import type { ImageRef } from '../types/chat';
import type { GenerationCompleteData } from '../types/dispatcher';
import { sendTurn } from './dispatcher/sendTurn';
import type { UseDispatcherOptions } from './dispatcher/types';
import { useDispatchGuard } from './dispatcher/useDispatchGuard';

export type { FlowData, PlanData } from './dispatcher/types';

/**
 * The ChatMode dispatcher: sends a chat message to the intent dispatcher and
 * turns its answer into chat messages and runs. The send itself lives in
 * `dispatcher/sendTurn`; how an answer reads, in `dispatcher/dispatchResult`.
 */
export function useDispatcher(options: UseDispatcherOptions) {
  const { isDispatchingRef, dispatching, cancelDispatch, tryBeginDispatch } = useDispatchGuard();
  // Store last generated crew for "ec"/"execute crew" command
  const lastGeneratedRef = useRef<GenerationCompleteData | null>(null);
  // Hold options in a ref (updated each render) so sendMessage can be a STABLE
  // callback. ChatWorkspace passes a fresh options literal every render, and a
  // sendMessage that depended on it churned the whole dispatcher object — which
  // churned ChatWorkspace's handleSend → ChatContainer's handleCommand, making
  // the memoized ChatMessage bubbles re-render on every tick anyway. Mirrors
  // the optionsRef pattern in useExecutionStream.
  const optionsRef = useRef(options);
  useEffect(() => {
    optionsRef.current = options;
  });

  const sendMessage = useCallback(
    (
      message: string,
      model?: string,
      tools?: string[],
      dispatchSuffix?: string,
      attachments?: string[],
      displayAs?: string,
      knowledgeFilePaths?: string[],
      images?: ImageRef[],
    ): Promise<void> =>
      sendTurn(
        { message, model, tools, dispatchSuffix, attachments, displayAs, knowledgeFilePaths, images },
        { options: optionsRef.current, tryBeginDispatch, lastGeneratedRef },
      ),
    [tryBeginDispatch],
  );

  const setLastGenerated = useCallback((data: GenerationCompleteData) => {
    lastGeneratedRef.current = data;
  }, []);

  // Stable object identity between dispatches (the callbacks are stable, and
  // `dispatching` flips once at each end): ChatWorkspace re-renders on it, but
  // not on every render.
  return useMemo(
    () => ({ sendMessage, isDispatching: isDispatchingRef, dispatching, cancelDispatch, setLastGenerated }),
    [sendMessage, isDispatchingRef, dispatching, cancelDispatch, setLastGenerated],
  );
}
