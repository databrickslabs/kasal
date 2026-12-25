import { useEffect, useLayoutEffect, useState } from 'react';
import { useShallow } from 'zustand/react/shallow';
import { useErrorStore } from '../../../../../../store/error';
import { isReactFlowErrorMessage, isSuppressedConsoleError } from '../../../lib/crewCanvasElements';

/** The slice of the error store the crew canvas reads. */
export const useCanvasErrorStore = () => useErrorStore(useShallow(state => ({
  showError: state.showError,
  errorMessage: state.errorMessage,
  setErrorMessage: state.setErrorMessage,
  clearError: state.clearError,
})));

export type CanvasErrorStore = ReturnType<typeof useCanvasErrorStore>;

/**
 * Silences React Flow's ResizeObserver console noise, routes React Flow
 * render errors into the error store, and clears a pending error.
 */
export const useCanvasErrorGuards = (errorStore: CanvasErrorStore) => {
  useEffect(() => {
    const originalError = console.error;
    console.error = (msg, ...args) => {
      if (isSuppressedConsoleError(msg)) return;
      originalError(msg, ...args);
    };
    return () => {
      console.error = originalError;
    };
  }, []);

  useEffect(() => {
    const handleError = (event: ErrorEvent) => {
      if (isReactFlowErrorMessage(event.message)) {
        errorStore.setErrorMessage(event.message);
      }
    };
    window.addEventListener('error', handleError);
    return () => {
      window.removeEventListener('error', handleError);
    };
  }, [errorStore]);

  useEffect(() => {
    if (errorStore.showError) {
      errorStore.clearError();
    }
  }, [errorStore]);
};

/** True for the first 50ms after mount, so React Flow mounts into a laid-out box. */
export const useInitialRenderDelay = (): boolean => {
  const [isRendering, setIsRendering] = useState(true);
  useLayoutEffect(() => {
    setIsRendering(true);
    const timer = setTimeout(() => {
      setIsRendering(false);
    }, 50);
    return () => clearTimeout(timer);
  }, []);
  return isRendering;
};
