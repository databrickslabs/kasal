import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { ComposerTextarea } from './ComposerShell';

const image = new File(['x'], 'shot.png', { type: 'image/png' });
const text = new File(['x'], 'notes.txt', { type: 'text/plain' });

function renderTextarea(disabled = false) {
  const onPasteImages = vi.fn();
  render(
    <ComposerTextarea
      inputRef={{ current: null }}
      value=""
      placeholder="Ask"
      disabled={disabled}
      onChange={vi.fn()}
      onKeyDown={vi.fn()}
      onFocus={vi.fn()}
      onBlur={vi.fn()}
      onPasteImages={onPasteImages}
    />,
  );
  return { onPasteImages, box: screen.getByPlaceholderText('Ask') };
}

describe('ComposerTextarea paste', () => {
  it('attaches pasted images only', () => {
    const { onPasteImages, box } = renderTextarea();
    fireEvent.paste(box, { clipboardData: { files: [text, image], getData: () => '' } });
    expect(onPasteImages).toHaveBeenCalledWith([image]);
  });

  it('leaves a paste with no images (or no clipboard files) to the textarea', () => {
    const { onPasteImages, box } = renderTextarea();
    fireEvent.paste(box, { clipboardData: { files: [text], getData: () => '' } });
    fireEvent.paste(box, { clipboardData: { getData: () => 'plain text' } });
    expect(onPasteImages).not.toHaveBeenCalled();
  });

  it('ignores pastes while the composer is disabled', () => {
    const { onPasteImages, box } = renderTextarea(true);
    fireEvent.paste(box, { clipboardData: { files: [image], getData: () => '' } });
    expect(onPasteImages).not.toHaveBeenCalled();
  });
});
