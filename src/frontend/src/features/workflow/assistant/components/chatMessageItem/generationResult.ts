/** What an assistant message generated (an agent, a task or a crew plan), if anything. */
import type { ChatMessage } from '../../types/index';

export type GenerationResult =
  | { kind: 'agent'; agent: { name: string; role: string } }
  | { kind: 'task'; task: { name: string; description: string } }
  | { kind: 'crew'; crew: { agents?: Array<{ name: string }>; tasks?: Array<{ name: string }> } };

type Reader = (result: Record<string, unknown>) => GenerationResult | null;

const READERS: Record<string, Reader> = {
  generate_agent: (result) =>
    result.agent ? { kind: 'agent', agent: result.agent as { name: string; role: string } } : null,
  generate_task: (result) =>
    result.task ? { kind: 'task', task: result.task as { name: string; description: string } } : null,
  generate_crew: (result) =>
    result.crew ? { kind: 'crew', crew: result.crew as GenerationResultCrew } : null,
};

type GenerationResultCrew = Extract<GenerationResult, { kind: 'crew' }>['crew'];

/** The generated item an assistant message carries for its intent, or null. */
export function generationResultOf(message: ChatMessage): GenerationResult | null {
  if (message.type !== 'assistant' || !message.result || !message.intent) return null;
  const read = Object.prototype.hasOwnProperty.call(READERS, message.intent) ? READERS[message.intent] : undefined;
  return read ? read(message.result as Record<string, unknown>) : null;
}
