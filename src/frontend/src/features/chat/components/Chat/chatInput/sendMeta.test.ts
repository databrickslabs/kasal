import { describe, it, expect } from 'vitest';
import { buildSendMeta } from './sendMeta';
import type { Attachment } from './types';

const doc = (name: string, path?: string): Attachment => ({ id: name, name, size: 1, status: 'ready', kind: 'file', path });
const image = (name: string, extra: Partial<Attachment> = {}): Attachment => ({
  id: name, name, size: 1, status: 'ready', kind: 'image', assetId: `asset-${name}`, ...extra,
});
const none = { isSlash: false, documents: [], images: [], mcpServers: [] };

describe('buildSendMeta', () => {
  it('is empty for a plain message, and for a slash command whatever is attached', () => {
    expect(buildSendMeta(none)).toEqual({});
    expect(buildSendMeta({ isSlash: true, documents: [doc('a.pdf', 'p')], images: [image('i')], mcpServers: ['m'] }))
      .toEqual({});
  });

  it('attaches knowledge: the search tool, the names, the paths and a steering note', () => {
    const meta = buildSendMeta({ ...none, documents: [doc('a.pdf', '/v/a.pdf'), doc('b.txt')] });
    expect(meta.tools).toEqual(['DatabricksKnowledgeSearchTool']);
    expect(meta.attachments).toEqual(['a.pdf', 'b.txt']);
    expect(meta.knowledgeFilePaths).toEqual(['/v/a.pdf']);
    expect(meta.dispatchSuffix).toBe(
      '\n\n[Knowledge files attached: a.pdf, b.txt. Use the DatabricksKnowledgeSearchTool to search the uploaded documents before answering.]',
    );
  });

  it('omits knowledgeFilePaths when no document has a path', () => {
    expect(buildSendMeta({ ...none, documents: [doc('a.pdf')] })).not.toHaveProperty('knowledgeFilePaths');
  });

  it('carries image references, with their size only when known', () => {
    const meta = buildSendMeta({ ...none, images: [image('cat.png', { width: 640, height: 480 }), image('dog.png')] });
    expect(meta.images).toEqual([
      { id: 'asset-cat.png', name: 'cat.png', width: 640, height: 480 },
      { id: 'asset-dog.png', name: 'dog.png' },
    ]);
    expect(meta.dispatchSuffix).toBe('\n\n[Images attached: cat.png, dog.png. Use them where the request calls for a picture.]');
    expect(meta).not.toHaveProperty('tools');
  });

  it('steers the crew to the picked MCP servers, after the knowledge and image notes', () => {
    const meta = buildSendMeta({ isSlash: false, documents: [doc('a.pdf')], images: [image('i')], mcpServers: ['Genie: Sales', 'X'] });
    const suffix = meta.dispatchSuffix ?? '';
    expect(suffix.indexOf('[Knowledge files')).toBeLessThan(suffix.indexOf('[Images'));
    expect(suffix.endsWith(
      '[MCP data sources attached: Genie: Sales, X. Design the crew to answer using these sources — references like "here" or "this data" mean them.]',
    )).toBe(true);
  });
});
