import { useCallback, useEffect, useRef, useState, type MutableRefObject, type RefObject } from 'react';
import {
  BASE_PLACEHOLDER,
  HINT_INTERVAL_MS,
  LANDING_HINTS,
  growAndPlaceCaret,
  prefersReducedMotion,
} from './composerConfig';

/**
 * The typed text, mirrored into the parent's `draftRef` when it keeps one.
 * `valueRef` always holds the latest text, for work that finishes after a
 * render (the prompt rewrite checks it before applying).
 */
export function useDraftValue(draftRef?: MutableRefObject<string>, draftVersion?: number) {
  const [value, setValueState] = useState(() => draftRef?.current ?? '');
  const valueRef = useRef(value);
  // Written as it is set, not after the commit: a send that also posts a
  // message swaps composers in the same render, and the new one must read ''.
  const setValue = useCallback((next: string) => {
    if (draftRef) draftRef.current = next;
    valueRef.current = next;
    setValueState(next);
  }, [draftRef]);
  useEffect(() => {
    if (draftRef && draftVersion !== undefined) {
      valueRef.current = draftRef.current;
      setValueState(draftRef.current);
    }
  }, [draftRef, draftVersion]);
  return { value, setValue, valueRef };
}

/**
 * Apply an empty-state suggestion chip's text: populate the composer, focus it,
 * auto-grow to fit, and drop the caret at the end so the user can edit or send.
 * A nonce already applied is not applied again.
 */
export function usePrefill(
  prefill: { text: string; nonce: number } | undefined,
  setValue: (next: string) => void,
  leaveHistory: () => void,
  inputRef: RefObject<HTMLTextAreaElement>,
): void {
  const lastPrefillNonce = useRef<number | undefined>(undefined);
  useEffect(() => {
    if (!prefill || prefill.nonce === lastPrefillNonce.current) return;
    lastPrefillNonce.current = prefill.nonce;
    setValue(prefill.text);
    leaveHistory();
    const el = inputRef.current;
    if (el) growAndPlaceCaret(el);
  }, [prefill, setValue, leaveHistory, inputRef]);
}

/**
 * The visible placeholder. On the landing composer it rotates through the
 * deliverable hints while the composer is idle (empty + blurred) — frozen on
 * focus/typing, and a single static hint under reduced motion. Everywhere else
 * it is the stable base placeholder.
 */
export function useLandingPlaceholder(isLanding: boolean, value: string) {
  const [focused, setFocused] = useState(false);
  const [hintIndex, setHintIndex] = useState(0);
  const [reducedMotion] = useState(prefersReducedMotion);
  const rotating = isLanding && !value && !focused && !reducedMotion;
  useEffect(() => {
    if (!rotating) return;
    const id = setInterval(
      () => setHintIndex((i) => (i + 1) % LANDING_HINTS.length),
      HINT_INTERVAL_MS,
    );
    return () => clearInterval(id);
  }, [rotating]);

  const placeholder = !isLanding || focused || value
    ? BASE_PLACEHOLDER
    : LANDING_HINTS[hintIndex % LANDING_HINTS.length];
  const onFocus = useCallback(() => setFocused(true), []);
  const onBlur = useCallback(() => setFocused(false), []);
  return { placeholder, onFocus, onBlur };
}
