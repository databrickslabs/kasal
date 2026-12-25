// Event-type predicates that pick which specialised detail block the output
// dialog shows for an event.

export const isMemoryEventType = (type: string): boolean =>
  type === 'memory_operation' || type === 'memory_write' || type === 'memory_retrieval' || type.includes('memory');

export const isToolUsageEventType = (type: string): boolean =>
  type === 'tool_usage' || type === 'tool_result';

export const isGuardrailEventType = (type: string): boolean =>
  type === 'guardrail' || type.includes('guardrail');
