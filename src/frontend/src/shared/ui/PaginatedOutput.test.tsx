import React from 'react';
import { render, screen, fireEvent } from '@testing-library/react';
import { describe, it, expect } from 'vitest';
import { ThemeProvider, createTheme } from '@mui/material/styles';
import PaginatedOutput from './PaginatedOutput';

// Trace output (TraceTimelineContent, LlmEventDetails) renders through here as
// markdown, so it gets the chat answer's image policy.
const remote = 'https://images.example.org/c.png?d=1';
const md = `Result: ![chart](${remote}) ![logo](/logo192.png)\n\n[the source](https://example.com/page)`;

const renderOutput = (content: string) =>
  render(
    <ThemeProvider theme={createTheme()}>
      <PaginatedOutput content={content} showCopyButton={false} />
    </ThemeProvider>,
  );

describe('PaginatedOutput images', () => {
  it('shows a remote image as a placeholder and makes no request until clicked', () => {
    const { container } = renderOutput(md);
    expect(container.querySelector(`img[src="${remote}"]`)).toBeNull();
    expect(screen.getByRole('link', { name: 'Load image' })).toHaveAttribute('href', remote);
  });

  it('renders same-origin images directly and leaves links unchanged', () => {
    const { container } = renderOutput(md);
    expect(container.querySelector('img[src="/logo192.png"]')).not.toBeNull();
    const link = screen.getByRole('link', { name: 'the source' });
    expect(link).toHaveAttribute('href', 'https://example.com/page');
    expect(link).not.toHaveAttribute('target');
  });
});

describe('PaginatedOutput pagination', () => {
  const longContent = Array.from({ length: 30 }, (_, i) => `line ${i} ${'x'.repeat(40)}`).join('\n');
  const renderPaged = (props: Partial<React.ComponentProps<typeof PaginatedOutput>> = {}) =>
    render(
      <ThemeProvider theme={createTheme()}>
        <PaginatedOutput content={longContent} pageSize={500} enableMarkdown={false} {...props} />
      </ThemeProvider>,
    );

  it('splits long content into pages and switches between paged and show-all views', () => {
    renderPaged();
    expect(screen.getByText(/Page 1 of 3/)).toBeInTheDocument();
    expect(screen.getByText('Copy All')).toBeInTheDocument();
    expect(screen.queryByText('line 20', { exact: false })).toBeNull();

    fireEvent.click(screen.getByText('Show All'));
    expect(screen.getByText('Showing All')).toBeInTheDocument();
    expect(screen.queryByText(/Page 1 of 3/)).toBeNull();
    expect(screen.getByText(/line 29/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole('button', { name: 'Switch to Paginated View' }));
    expect(screen.getByText(/Page 1 of 3/)).toBeInTheDocument();
  });

  it('jumps to the last page and back to the first', () => {
    renderPaged();
    fireEvent.click(screen.getByLabelText('Last page').querySelector('button')!);
    expect(screen.getByText(/Page 3 of 3/)).toBeInTheDocument();
    fireEvent.click(screen.getByLabelText('First page').querySelector('button')!);
    expect(screen.getByText(/Page 1 of 3/)).toBeInTheDocument();
  });

  it('shows the size and no pager for short content', () => {
    renderPaged({ content: 'short', showCopyButton: true });
    expect(screen.getByText('Size: 5 B')).toBeInTheDocument();
    expect(screen.queryByText('Show All')).toBeNull();
    expect(screen.queryByText('Copy All')).toBeNull();
    expect(screen.getByText('Copy Page')).toBeInTheDocument();
  });

  it('pretty-prints object content and the ToolResult payload', () => {
    const { unmount } = renderPaged({ content: { a: 1 } });
    expect(screen.getByText(/"a": 1/)).toBeInTheDocument();
    unmount();
    renderPaged({ content: `ToolResult(result="{'b': 2}")` });
    expect(screen.getByText(/"b": 2/)).toBeInTheDocument();
  });
});
