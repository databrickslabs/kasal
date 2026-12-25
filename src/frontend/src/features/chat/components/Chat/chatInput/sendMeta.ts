import type { ImageRef } from '../../../types/chat';
import { KNOWLEDGE_TOOL } from './composerConfig';
import type { Attachment, SendMeta } from './types';

/**
 * What a sent message carries beyond its text. The steering notes ride in
 * `dispatchSuffix`, which reaches the DISPATCH payload only — the chat shows
 * just what the user typed.
 */

export interface SendMetaInput {
  /** Slash commands are literal: they never get the extras below. */
  isSlash: boolean;
  /** Ready knowledge documents. */
  documents: Attachment[];
  /** Ready images (stored assets). */
  images: Attachment[];
  /** MCP servers picked via the "+" menu. */
  mcpServers: string[];
}

/**
 * Attached knowledge: the knowledge-search tool, the files' names (chips on the
 * message) and their PATHS, which scope the search to these files so the run
 * grounds on the just-uploaded document instead of group-wide search picking
 * another file.
 */
function knowledgeMeta(documents: Attachment[]): { meta: SendMeta; note: string } | null {
  if (documents.length === 0) return null;
  const names = documents.map((a) => a.name);
  const paths = documents.map((a) => a.path).filter((p): p is string => Boolean(p));
  return {
    meta: { tools: [KNOWLEDGE_TOOL], attachments: names, ...(paths.length ? { knowledgeFilePaths: paths } : {}) },
    note: `\n\n[Knowledge files attached: ${names.join(', ')}. Use the ${KNOWLEDGE_TOOL} to search the uploaded documents before answering.]`,
  };
}

/**
 * Attached images: their ids ride along so the run can tell the agents how to
 * place them (<img src="asset:<id>">); the generator is told they exist so a
 * deck or page is planned WITH them.
 */
function imageMeta(images: Attachment[]): { images: ImageRef[]; note: string } | null {
  if (images.length === 0) return null;
  return {
    images: images.map((a) => ({
      id: a.assetId as string,
      name: a.name,
      ...(a.width ? { width: a.width } : {}),
      ...(a.height ? { height: a.height } : {}),
    })),
    note: `\n\n[Images attached: ${images.map((a) => a.name).join(', ')}. Use them where the request calls for a picture.]`,
  };
}

/**
 * MCP servers picked via the "+" menu steer the crew GENERATION around them.
 * The picker only equips tools at run time — without this note an ambiguous
 * prompt ("what can I ask here?") generates a crew unrelated to the selected
 * data sources, which then never queries them.
 */
function mcpNote(mcpServers: string[]): string {
  if (mcpServers.length === 0) return '';
  return `\n\n[MCP data sources attached: ${mcpServers.join(', ')}. Design the crew to answer using these sources — references like "here" or "this data" mean them.]`;
}

/**
 * The message's extras; `{}` when there are none, so a plain message is a
 * clean single-arg send. The "Workspace memory" scope is not here: the store
 * owns it and it is read at execution time.
 */
export function buildSendMeta(input: SendMetaInput): SendMeta {
  if (input.isSlash) return {};
  const knowledge = knowledgeMeta(input.documents);
  const images = imageMeta(input.images);
  const dispatchSuffix = (knowledge?.note ?? '') + (images?.note ?? '') + mcpNote(input.mcpServers);
  return {
    ...(knowledge ? { tools: knowledge.meta.tools } : {}),
    ...(dispatchSuffix ? { dispatchSuffix } : {}),
    ...(knowledge ? { attachments: knowledge.meta.attachments } : {}),
    ...(knowledge?.meta.knowledgeFilePaths ? { knowledgeFilePaths: knowledge.meta.knowledgeFilePaths } : {}),
    ...(images ? { images: images.images } : {}),
  };
}
