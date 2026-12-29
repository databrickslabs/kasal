/**
 * Tests for MessageRenderer.
 *
 * Covers:
 * - renderWithLinks: URL detection and rendering as clickable links
 * - MessageContent: markdown vs plain text path selection, and the ReactMarkdown
 *   renderers for paragraphs, lists, links, headers and blockquotes
 * - Security hardening: URL sanitization, blocked images, sanitized links
 *
 * Inline code, slash commands, fenced code blocks, mixed content and edge
 * cases live in MessageRenderer.inlineCode.test.tsx.
 *
 * NOTE: The isMarkdown() utility requires at least one markdown pattern
 * (bold, headers, lists, links, code blocks, blockquotes) for content to
 * enter the ReactMarkdown rendering path. Inline backtick code alone does
 * not trigger markdown mode. All tests for the code renderer therefore
 * include a markdown marker (e.g. bold text) alongside inline code.
 */

import { render, screen } from '@testing-library/react';
import { vi, describe, it, expect, beforeEach, afterEach } from 'vitest';
import { MessageContent } from './MessageRenderer';
import { renderWithLinks, sanitizeUrl } from './messageRendererUtils';

vi.mock('./CodeBlock', async () => (await import('./MessageRenderer.testUtils')).codeBlockModule());

describe('MessageRenderer', () => {
  // ─── renderWithLinks ──────────────────────────────────────────────

  describe('renderWithLinks', () => {
    it('returns plain text when no URLs are present', () => {
      const result = renderWithLinks('Hello world');
      const { container } = render(<>{result}</>);
      expect(container.textContent).toBe('Hello world');
      expect(container.querySelector('a')).toBeNull();
    });

    it('renders a single URL as a clickable link', () => {
      const result = renderWithLinks('Visit https://example.com for more');
      const { container } = render(<>{result}</>);
      const link = container.querySelector('a');
      expect(link).not.toBeNull();
      expect(link).toHaveAttribute('href', 'https://example.com');
      expect(link).toHaveAttribute('target', '_blank');
      expect(link).toHaveAttribute('rel', 'noopener noreferrer');
    });

    it('renders the external link icon next to URLs', () => {
      const result = renderWithLinks('Go to https://example.com now');
      const { container } = render(<>{result}</>);
      const svg = container.querySelector('svg');
      expect(svg).not.toBeNull();
    });

    it('renders multiple URLs in the same text', () => {
      const result = renderWithLinks(
        'See https://example.com and https://other.com for details'
      );
      const { container } = render(<>{result}</>);
      const links = container.querySelectorAll('a');
      expect(links).toHaveLength(2);
      expect(links[0]).toHaveAttribute('href', 'https://example.com');
      expect(links[1]).toHaveAttribute('href', 'https://other.com');
    });

    it('handles text that is only a URL', () => {
      const result = renderWithLinks('https://example.com');
      const { container } = render(<>{result}</>);
      const link = container.querySelector('a');
      expect(link).not.toBeNull();
      expect(link).toHaveAttribute('href', 'https://example.com');
      expect(container.textContent).toContain('https://example.com');
    });

    it('preserves surrounding text around URLs', () => {
      const result = renderWithLinks('Before https://example.com after');
      const { container } = render(<>{result}</>);
      expect(container.textContent).toContain('Before');
      expect(container.textContent).toContain('after');
    });

    it('handles http (non-https) URLs', () => {
      const result = renderWithLinks('Link: http://example.com here');
      const { container } = render(<>{result}</>);
      const link = container.querySelector('a');
      expect(link).not.toBeNull();
      expect(link).toHaveAttribute('href', 'http://example.com');
    });
  });

  // ─── MessageContent ───────────────────────────────────────────────

  describe('MessageContent', () => {
    let chatCommandHandler: ReturnType<typeof vi.fn>;

    beforeEach(() => {
      chatCommandHandler = vi.fn();
      window.addEventListener('chatCommandClick', chatCommandHandler);
    });

    afterEach(() => {
      window.removeEventListener('chatCommandClick', chatCommandHandler);
    });

    // ── plain text (non-markdown) ─────────────────────────────────

    describe('plain text rendering (non-markdown)', () => {
      it('renders plain text without markdown processing', () => {
        render(<MessageContent content="Hello world" />);
        expect(screen.getByText('Hello world')).toBeInTheDocument();
      });

      it('renders URLs as links in plain text mode', () => {
        const { container } = render(
          <MessageContent content="Visit https://example.com today" />
        );
        const link = container.querySelector('a');
        expect(link).not.toBeNull();
        expect(link).toHaveAttribute('href', 'https://example.com');
      });

      it('renders plain text without wrapping in markdown elements', () => {
        const { container } = render(
          <MessageContent content="Just some simple text" />
        );
        // No markdown-generated paragraph wrappers
        expect(container.querySelector('p')).toBeNull();
      });

      it('falls through to renderWithLinks for non-markdown inline code', () => {
        // Backtick-only content without other markdown markers is plain text
        const { container } = render(
          <MessageContent content="Use the `thing` here" />
        );
        // Should render as plain text, no <code> elements
        expect(container.querySelector('code')).toBeNull();
        expect(container.textContent).toContain('`thing`');
      });
    });

    // ── markdown structural renderers ─────────────────────────────

    describe('markdown rendering', () => {
      it('renders bold text', () => {
        const { container } = render(
          <MessageContent content="This is **bold** text" />
        );
        const strong = container.querySelector('strong');
        expect(strong).not.toBeNull();
        expect(strong!.textContent).toBe('bold');
      });

      it('renders headers', () => {
        const { container } = render(
          <MessageContent content="# Header One" />
        );
        const header = container.querySelector('h1');
        expect(header).not.toBeNull();
        expect(header!.textContent).toBe('Header One');
      });

      it('renders unordered lists with compact spacing', () => {
        const { container } = render(
          <MessageContent content={'- Item one\n- Item two'} />
        );
        const ul = container.querySelector('ul');
        expect(ul).not.toBeNull();
        expect(ul!.style.margin).toBe('2px 0px');
        expect(ul!.style.paddingLeft).toBe('20px');

        const items = container.querySelectorAll('li');
        expect(items.length).toBeGreaterThanOrEqual(2);
        items.forEach((li) => {
          expect(li.style.margin).toBe('0px');
          expect(li.style.padding).toBe('0px');
        });
      });

      it('renders ordered lists with compact spacing', () => {
        const { container } = render(
          <MessageContent content={'1. First\n2. Second\n3. Third'} />
        );
        const ol = container.querySelector('ol');
        expect(ol).not.toBeNull();
        expect(ol!.style.margin).toBe('2px 0px');
        expect(ol!.style.paddingLeft).toBe('32px');
      });

      it('renders paragraphs with compact spacing', () => {
        const { container } = render(
          <MessageContent content="**bold** paragraph text here" />
        );
        const p = container.querySelector('p');
        expect(p).not.toBeNull();
        expect(p!.style.margin).toBe('4px 0px');
      });

      it('renders markdown links with external icon', () => {
        const { container } = render(
          <MessageContent content="Click [here](https://example.com) for info" />
        );
        const link = container.querySelector('a');
        expect(link).not.toBeNull();
        expect(link).toHaveAttribute('href', 'https://example.com');
        expect(link).toHaveAttribute('target', '_blank');
        expect(link).toHaveAttribute('rel', 'noopener noreferrer');
        const svg = link!.querySelector('svg');
        expect(svg).not.toBeNull();
      });

      it('renders blockquotes', () => {
        const { container } = render(
          <MessageContent content="> This is a quote" />
        );
        const blockquote = container.querySelector('blockquote');
        expect(blockquote).not.toBeNull();
      });
    });

  });

  // -------------------------------------------------------------------------
  // Security hardening tests (Phase 1 — Databricks AI Security, Feb 2026)
  // -------------------------------------------------------------------------
  describe('security hardening', () => {
    describe('sanitizeUrl()', () => {
      it('blocks javascript: scheme', () => {
        expect(sanitizeUrl('javascript:alert(1)')).toBe('');
      });

      it('blocks javascript: scheme with leading whitespace', () => {
        expect(sanitizeUrl('  javascript:alert(1)')).toBe('');
      });

      it('blocks javascript: scheme in mixed-case', () => {
        expect(sanitizeUrl('JavaScript:void(0)')).toBe('');
      });

      it('blocks data: scheme (potential XSS and exfiltration vector)', () => {
        expect(sanitizeUrl('data:text/html,<script>alert(1)</script>')).toBe('');
      });

      it('blocks vbscript: scheme', () => {
        expect(sanitizeUrl('vbscript:msgbox(1)')).toBe('');
      });

      it('allows https: scheme', () => {
        const url = 'https://example.com/path?q=1';
        expect(sanitizeUrl(url)).toBe(url);
      });

      it('allows http: scheme', () => {
        const url = 'http://example.com';
        expect(sanitizeUrl(url)).toBe(url);
      });

      it('returns empty string for undefined', () => {
        expect(sanitizeUrl(undefined)).toBe('');
      });

      it('returns empty string for null', () => {
        expect(sanitizeUrl(null)).toBe('');
      });

      it('returns empty string for empty string', () => {
        expect(sanitizeUrl('')).toBe('');
      });
    });

    describe('MessageContent — image rendering blocked', () => {
      it('does not render an <img> tag from markdown image syntax', () => {
        // Use a bold prefix so isMarkdown() returns true and we enter ReactMarkdown path
        const { container } = render(
          <MessageContent content={'**Note:** ![exfil](https://evil.com/track.gif)'} />
        );
        // No img elements should be in the DOM — disallowedElements drops them
        expect(container.querySelector('img')).toBeNull();
      });

      it('does not render an <img> tag for data: URI images', () => {
        const { container } = render(
          <MessageContent content={'**Note:** ![x](data:image/gif;base64,R0lGODlhAQABAAAAACH5BAEKAAEALAAAAAABAAEAAAICTAEAOw==)'} />
        );
        expect(container.querySelector('img')).toBeNull();
      });
    });

    describe('MessageContent — link sanitization', () => {
      it('does not create a clickable javascript: link', () => {
        const { container } = render(
          <MessageContent content={'**Note:** [click me](javascript:alert(1))'} />
        );
        // The anchor (if rendered at all) must not have a javascript: href
        const anchors = container.querySelectorAll('a');
        anchors.forEach((a) => {
          expect(a.getAttribute('href') ?? '').not.toContain('javascript:');
        });
      });

      it('renders javascript: link text as plain text span, not a clickable anchor', () => {
        const { container } = render(
          <MessageContent content={'**Note:** [dangerous link](javascript:alert(1))'} />
        );
        // Text should be visible but no <a> element with a dangerous href
        expect(container.textContent).toContain('dangerous link');
        const anchors = Array.from(container.querySelectorAll('a'));
        const dangerousAnchors = anchors.filter(
          (a) => (a.getAttribute('href') ?? '').toLowerCase().startsWith('javascript:')
        );
        expect(dangerousAnchors).toHaveLength(0);
      });

      it('renders safe https: links as clickable anchors', () => {
        const { container } = render(
          <MessageContent content={'**Note:** [visit](https://example.com)'} />
        );
        const anchors = container.querySelectorAll('a');
        expect(anchors.length).toBeGreaterThan(0);
        const link = Array.from(anchors).find(
          (a) => (a.getAttribute('href') ?? '').includes('example.com')
        );
        expect(link).toBeTruthy();
        expect(link!.getAttribute('href')).toBe('https://example.com');
      });

      it('sets rel="noopener noreferrer" on all rendered links', () => {
        const { container } = render(
          <MessageContent content={'**Note:** [visit](https://example.com)'} />
        );
        const anchors = container.querySelectorAll('a');
        anchors.forEach((a) => {
          const rel = a.getAttribute('rel') ?? '';
          expect(rel).toContain('noopener');
          expect(rel).toContain('noreferrer');
        });
      });
    });

    describe('renderWithLinks — plain text link sanitization', () => {
      it('renders a plain https URL as a clickable link', () => {
        const { container } = render(
          <>{renderWithLinks('Visit https://example.com for more.')}</>
        );
        const link = container.querySelector('a');
        expect(link).not.toBeNull();
        expect(link!.getAttribute('href')).toBe('https://example.com');
      });

      it('does not create a clickable link for javascript: URIs in plain text', () => {
        const { container } = render(
          <>{renderWithLinks('Click javascript:alert(1) please')}</>
        );
        const anchors = container.querySelectorAll('a');
        anchors.forEach((a) => {
          expect(a.getAttribute('href') ?? '').not.toContain('javascript:');
        });
      });
    });
  });
});
