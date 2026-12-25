import { describe, it, expect, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import type { RefObject } from 'react';
import { useDraftValue, usePrefill } from './useComposerText';

describe('useDraftValue', () => {
  it('mirrors the text into the parent draft, and shows a draft the parent rewrote', () => {
    const draftRef = { current: 'kept' };
    const { result, rerender } = renderHook(({ version }) => useDraftValue(draftRef, version), {
      initialProps: { version: 0 },
    });
    expect(result.current.value).toBe('kept');
    act(() => result.current.setValue('typed'));
    expect(draftRef.current).toBe('typed');
    expect(result.current.valueRef.current).toBe('typed');
    draftRef.current = 'from parent';
    rerender({ version: 1 });
    expect(result.current.value).toBe('from parent');
    expect(result.current.valueRef.current).toBe('from parent');
  });

  it('starts empty without a parent draft', () => {
    const { result } = renderHook(() => useDraftValue());
    expect(result.current.value).toBe('');
  });
});

describe('usePrefill', () => {
  it('sets the text and leaves history even before the textarea is mounted', () => {
    const setValue = vi.fn();
    const leave = vi.fn();
    const inputRef: RefObject<HTMLTextAreaElement> = { current: null };
    renderHook(() => usePrefill({ text: 'Make a deck', nonce: 1 }, setValue, leave, inputRef));
    expect(setValue).toHaveBeenCalledWith('Make a deck');
    expect(leave).toHaveBeenCalled();
  });
});
