import { useEffect, type RefObject } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { useKnowledgeConfigStore } from '../../../../store/knowledgeConfigStore';
import type { ChatMessage } from '../types';
import type { SaveChatMessage, SetChatMessages } from './builderMessages';

interface ComposerEffectsOptions {
  inputRef: RefObject<HTMLInputElement>;
  isLoading: boolean;
  isVisible: boolean;
  onLoadingStateChange?: (isLoading: boolean) => void;
  setInputValue: (value: string) => void;
  setMessages: SetChatMessages;
  saveMessageToBackend: SaveChatMessage;
}

/** Focuses the composer on mount, retrying while the panel settles in. */
function useInitialFocus(inputRef: RefObject<HTMLInputElement>) {
  useEffect(() => {
    const focusAttempts = [0, 100, 300, 500, 1000];
    const timeouts: NodeJS.Timeout[] = [];

    focusAttempts.forEach(delay => {
      const timeoutId = setTimeout(() => {
        inputRef.current?.focus();
      }, delay);
      timeouts.push(timeoutId);
    });

    return () => {
      timeouts.forEach(clearTimeout);
    };
  }, [inputRef]);
}

/** Focuses the composer shortly after `active` becomes true. */
function useFocusWhen(active: boolean, inputRef: RefObject<HTMLInputElement>) {
  useEffect(() => {
    if (active) {
      const timeoutId = setTimeout(() => {
        inputRef.current?.focus();
      }, 100);
      return () => clearTimeout(timeoutId);
    }
  }, [active, inputRef]);
}

/**
 * Window events the composer answers: a clicked slash command fills it, and a
 * failed SaveCrew/SaveFlow is reported in the conversation.
 */
function useChatWindowEvents({ inputRef, setInputValue, setMessages, saveMessageToBackend }: ComposerEffectsOptions) {
  useEffect(() => {
    const handleCommandClick = (event: Event) => {
      const { command } = (event as CustomEvent).detail;
      setInputValue(command);
      setTimeout(() => inputRef.current?.focus(), 50);
    };
    window.addEventListener('chatCommandClick', handleCommandClick);
    return () => window.removeEventListener('chatCommandClick', handleCommandClick);
  }, [inputRef, setInputValue]);

  useEffect(() => {
    const handleSaveError = (event: Event) => {
      const { message: errorMsg } = (event as CustomEvent).detail;
      const errorMessage: ChatMessage = {
        id: `msg-${Date.now()}`,
        type: 'assistant',
        content: `❌ ${errorMsg}`,
        timestamp: new Date(),
      };
      setMessages(prev => [...prev, errorMessage]);
      saveMessageToBackend(errorMessage);
    };
    window.addEventListener('saveError', handleSaveError);
    return () => window.removeEventListener('saveError', handleSaveError);
  }, [setMessages, saveMessageToBackend]);
}

/** Loading notifications, composer focus and the window events the composer answers. */
export function useComposerEffects(options: ComposerEffectsOptions) {
  const { inputRef, isLoading, isVisible, onLoadingStateChange } = options;
  const { checkConfiguration } = useKnowledgeConfigStore(useShallow(s => ({ checkConfiguration: s.checkConfiguration })));

  useEffect(() => {
    if (onLoadingStateChange) {
      onLoadingStateChange(isLoading);
    }
  }, [isLoading, onLoadingStateChange]);

  useInitialFocus(inputRef);
  useChatWindowEvents(options);
  useFocusWhen(!isLoading, inputRef);
  useFocusWhen(isVisible, inputRef);

  // Initialize knowledge configuration on mount
  useEffect(() => {
    checkConfiguration();
  }, [checkConfiguration]);
}
