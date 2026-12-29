/**
 * LLM rows: requests, responses, failures, rate limits and context compaction.
 */

import type { Trace } from '../../../../types/execution/trace';
import { isRedactedReasoning } from '../../../../shared/lib/reasoning';
import { extractExtraData, getField, isMemoryLabelling, parseTraceMetadata } from './traceFields';
import type { EventProcessorRegistry, ProcessedEvent } from './traceEventTypes';

interface PurposeLabels {
  compose: string;
  memory: string;
  fallback: string;
}

const REQUEST_LABELS: PurposeLabels = {
  compose: 'A2UI Compose Request',
  memory: 'Memory Labelling',
  fallback: 'LLM Request',
};

const RESPONSE_LABELS: PurposeLabels = {
  compose: 'A2UI Compose Response',
  memory: 'Memory Labels',
  fallback: 'LLM Response',
};

/**
 * Whose call this is. Both A2UI composition and memory labelling fire AFTER the
 * task finished, so an unlabelled row reads as the agent still working.
 */
function llmPurposeLabel(
  metadata: Record<string, unknown> | null,
  labels: PurposeLabels,
): string {
  if (metadata?.llm_purpose === 'a2ui_compose') {
    const attempt = metadata.attempt as number | undefined;
    return `${labels.compose}${attempt ? ` #${attempt}` : ''}`;
  }
  return isMemoryLabelling(metadata) ? labels.memory : labels.fallback;
}

/** Length of an output's text: the string itself, or its `content` field. */
function outputContentLength(output: Trace['output']): number {
  if (!output) return 0;
  if (typeof output === 'string') return output.length;
  if (typeof output === 'object' && 'content' in output) {
    return String((output as Record<string, unknown>).content || '').length;
  }
  return 0;
}

/**
 * The true size of an LLM response: metadata first (output_length from the
 * backend, or content_chars recorded when the list response trimmed this row),
 * then the output itself.
 */
function llmResponseLength(trace: Trace, metadata: Record<string, unknown> | null): number {
  if (metadata?.content_chars) return metadata.content_chars as number;
  if (metadata?.output_length) return metadata.output_length as number;
  return outputContentLength(trace.output);
}

/**
 * Flag reasoning in the row itself so it is discoverable without opening the
 * detail pane — otherwise the only hint that a model exposed its thinking is a
 * collapsed section one click away. The REDACTED sentinel gets its own wording:
 * the model did think, the provider just withheld it, and saying plain
 * "reasoning" would promise text the pane cannot show.
 */
function reasoningSuffix(metadata: Record<string, unknown> | null): string {
  const rawReasoning = typeof metadata?.reasoning === 'string'
    ? (metadata.reasoning as string).trim()
    : '';
  if (!rawReasoning) return '';
  return isRedactedReasoning(rawReasoning) ? ' · reasoning hidden' : ' · reasoning';
}

/** The model's own name, without its provider/endpoint prefix. */
function shortModelName(modelName: string): string {
  const modelParts = modelName.split('/');
  return modelParts[modelParts.length - 1];
}

/**
 * The prompt's size. `prompt_chars` is the TRUE length, recorded when the list
 * response trimmed the copy it shipped. Reading length off the trimmed string
 * would report the preview size — "(2,000 chars)" for a 34,000-char prompt is
 * not a smaller truth, it is a wrong one.
 */
function llmCallPromptLength(trace: Trace): number {
  return (getField(trace, 'prompt_chars') as number)
    ?? (getField(trace, 'prompt_length') as number)
    ?? ((getField(trace, 'prompt') as string)?.length || 0);
}

/** An llm_request row's prompt size: the recorded length, else the output's. */
function llmRequestPromptLength(trace: Trace): number {
  const extra = extractExtraData(trace);
  if (typeof extra?.prompt_length === 'number') {
    return extra.prompt_length;
  }
  if (!trace.output) {
    return 0;
  }
  const outputStr = typeof trace.output === 'string'
    ? trace.output
    : JSON.stringify(trace.output);
  return outputStr.length;
}

/** Token counts the way the compaction row shows them: 12.3k, or 950. */
function compactTokens(tokens: number): string {
  return tokens >= 1000 ? `${(tokens / 1000).toFixed(1)}k` : String(tokens);
}

/** The compaction row's text from its token counts and dropped messages. */
function compactionDescription(num: (field: string) => number | undefined): string {
  const before = num('tokens_before');
  const after = num('tokens_after');
  const dropped = num('messages_compacted');
  const window = num('window');

  let description = 'Context Compacted';
  if (before !== undefined && after !== undefined) {
    description += ` — ${compactTokens(before)} → ${compactTokens(after)} tokens`;
  }
  if (window !== undefined) {
    description += ` (budget ${compactTokens(window)})`;
  }
  if (dropped) {
    description += `, ${dropped} message${dropped === 1 ? '' : 's'} dropped`;
  }
  return description;
}

export const LLM_EVENT_PROCESSORS: EventProcessorRegistry = {
  // LLM Call (prompt sent to LLM)
  llm_call: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);

    // OTel rows put the served model in output.extra_data.model, while older
    // rows put it in trace_metadata. Read both so the timeline names the model
    // that handled each individual request, including fallback requests.
    const modelName = String(getField(trace, 'model') || '');
    const messageCount = getField(trace, 'message_count') as number | undefined;
    const promptLen = llmCallPromptLength(trace);

    // Whose call this is. Both of these fire AFTER the task finished, so an
    // unlabelled row reads as the agent still working: the memory layer tagging
    // the record it just saved, and A2UI composing the answer into a surface.
    const label = llmPurposeLabel(metadata, REQUEST_LABELS);

    let description = modelName ? `${label} — ${shortModelName(modelName)}` : label;
    if (promptLen > 0) {
      description += ` (${promptLen.toLocaleString()} chars)`;
    } else if (messageCount) {
      description += ` (${messageCount} messages)`;
    }

    return { type: 'llm', description };
  },

  // LLM Call Failed
  llm_call_failed: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const error = (metadata?.error as string) || 'LLM call failed';
    const description = error.length > 100 ? error.substring(0, 97) + '...' : error;
    return { type: 'error', description: `LLM Error: ${description}` };
  },

  // LLM Response
  llm_response: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const outputLen = llmResponseLength(trace, metadata);

    // Set only when a router (Jev Router) answered with a different model than
    // the request named, so the row says which model actually replied.
    const served = String(getField(trace, 'served_model') || '');
    const label = llmPurposeLabel(metadata, RESPONSE_LABELS) + (served ? ` — ${served}` : '');
    const suffix = reasoningSuffix(metadata);
    const description = outputLen > 0
      ? `${label} (${outputLen.toLocaleString()} chars)${suffix}`
      : `${label}${suffix}`;

    return { type: 'llm_response', description };
  },

  // Rate Limit
  rate_limit: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);

    const model = (metadata?.model as string) || '';
    const attempt = metadata?.attempt ? `(attempt ${metadata.attempt})` : '';

    const description = model
      ? `Rate Limit: ${model} ${attempt}`.trim()
      : `Rate Limit ${attempt}`.trim();

    return { type: 'rate_limit', description };
  },

  // LLM Request
  llm_request: (trace: Trace): ProcessedEvent => {
    const modelName = String(getField(trace, 'model') || '');
    const promptLength = llmRequestPromptLength(trace);

    let description = 'LLM Request';
    if (modelName) {
      description += ` — ${shortModelName(modelName)}`;
    }
    if (promptLength > 0) {
      description += ` (${promptLength.toLocaleString()} chars)`;
    }

    return { type: 'llm_request', description };
  },

  // Context Compaction — the conversation was trimmed to fit the model window.
  // Lossy, so the row leads with WHAT was dropped and against which budget: a
  // run that compacts repeatedly is losing tool results it still needs, which
  // is what drives an agent to re-query and burn its round budget.
  context_compaction: (trace: Trace): ProcessedEvent => {
    const metadata = parseTraceMetadata(trace);
    const extra = extractExtraData(trace);
    const num = (field: string): number | undefined => {
      const value = (metadata?.[field] ?? extra?.[field]) as unknown;
      return typeof value === 'number' ? value : undefined;
    };

    return { type: 'context_compaction', description: compactionDescription(num) };
  },
};
