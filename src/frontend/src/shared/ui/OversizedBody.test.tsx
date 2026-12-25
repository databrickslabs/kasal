import { render, screen, fireEvent } from '@testing-library/react';
import { describe, it, expect, vi } from 'vitest';
import { LARGE_BODY_BYTES } from './OversizedBody';
import { bodyChars } from './oversizedBodyUtils';
import OversizedBody from './OversizedBody';

describe('bodyChars', () => {
  it('measures a string by length and an object by its JSON text', () => {
    expect(bodyChars('abcd')).toBe(4);
    expect(bodyChars({ a: 1 })).toBe('{"a":1}'.length);
    expect(bodyChars(null)).toBe(0);
  });
});

describe('OversizedBody', () => {
  it('draws a body at or under the limit straight away', () => {
    const child = vi.fn(() => <p>small body</p>);
    const Child = () => child();
    render(
      <OversizedBody size={LARGE_BODY_BYTES} label="This result">
        <Child />
      </OversizedBody>,
    );
    expect(screen.getByText('small body')).toBeTruthy();
    expect(child).toHaveBeenCalledTimes(1);
  });

  it('does not mount a large body until "Show" is pressed', () => {
    const child = vi.fn(() => <p>big body</p>);
    const Child = () => child();
    render(
      <OversizedBody size={3_400_000} label="This result">
        <Child />
      </OversizedBody>,
    );

    expect(child).not.toHaveBeenCalled();
    expect(screen.queryByText('big body')).toBeNull();
    expect(screen.getByText(/This result is 3.4 MB/)).toBeTruthy();

    fireEvent.click(screen.getByRole('button', { name: 'Show' }));

    expect(screen.getByText('big body')).toBeTruthy();
    expect(child).toHaveBeenCalled();
  });

  it('starts open when the reader already asked to see it', () => {
    render(
      <OversizedBody size={3_400_000} label="This result" defaultExpanded>
        <span>opened body</span>
      </OversizedBody>,
    );
    expect(screen.getByText('opened body')).toBeTruthy();
    expect(screen.queryByRole('button', { name: 'Show' })).toBeNull();
  });
});
