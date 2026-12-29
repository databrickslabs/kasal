/**
 * Shared mocks and helpers for the MessageRenderer test files.
 *
 * Each test file registers the CodeBlock mock with
 * `vi.mock('./CodeBlock', async () => (await import('./MessageRenderer.testUtils')).codeBlockModule())`.
 */

// Mock CodeBlock so fenced code block tests can inspect rendered output
export const codeBlockModule = () => ({
  CodeBlock: ({ language, code }: { language: string; code: string }) => (
    <pre
      data-testid="code-block"
      data-language={language}
      style={{
        padding: '12px',
        maxHeight: '400px',
        overflow: 'auto',
        fontFamily: 'monospace',
        fontSize: '0.875em',
      }}
    >
      <code className={language ? `language-${language}` : ''}>{code}</code>
    </pre>
  ),
});

// Helper: wraps inline code content with a bold marker so isMarkdown() returns true
// and the content flows through ReactMarkdown with custom renderers.
export const md = (text: string) => `**Note:** ${text}`;
