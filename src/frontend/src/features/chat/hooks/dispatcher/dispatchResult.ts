/**
 * Reading a dispatch result: which intent it really is, the assistant text it
 * answers with, the result type the chat bubble renders, and the crew a
 * non-streaming generation produced. Pure — no store, no network.
 */
import type {
  CatalogListResult,
  CatalogNoMatchResult,
  DispatchResult,
  FlowListResult,
  GenerationCompleteData,
  IntentType,
} from '../../types/dispatcher';

export type EffectiveIntent = IntentType | 'catalog_no_match';

type GenerationRecord = Record<string, unknown>;

const PROCESSED = 'Your request has been processed.';
const HELP_FALLBACK = "I'm not sure what you want to do. Try `/help` for available commands.";
const NOT_GENERATED = 'I understood your request but could not generate a result. Please try again.';
const CREW_COMPLETE = 'Crew generation complete!';

export const GENERATE_INTENTS: readonly EffectiveIntent[] = [
  'generate_agent',
  'generate_task',
  'generate_crew',
  'generate_plan',
];

/** Intents whose answer is just the result's own `message`. */
const MESSAGE_INTENTS: readonly EffectiveIntent[] = [
  'execute_crew',
  'execute_flow',
  'catalog_save',
  'catalog_schedule',
  'catalog_help',
  'catalog_delete',
  'flow_delete',
  'flow_save',
  'configure_crew',
];

/**
 * The intent to ACT on, after "Use existing" routing has resolved.
 *
 * `catalog_route` is a routing decision, not an outcome: what comes back is an
 * ordinary `execute_crew` / `execute_flow` — deliberately, so nothing
 * downstream needed changing — or a `catalog_no_match`. Collapsing it here
 * means every table below stays keyed on what actually happened, instead of
 * growing a parallel set of routed cases.
 */
export function effectiveIntent(result: DispatchResult): EffectiveIntent {
  const { dispatcher, generation_result } = result;
  if (dispatcher.intent !== 'catalog_route') return dispatcher.intent;
  const type = (generation_result as GenerationRecord | null)?.type;
  if (type === 'execute_crew' || type === 'execute_flow') return type;
  return 'catalog_no_match';
}

const hasMembers = (data: GenerationCompleteData) => data.agents.length > 0 || data.tasks.length > 0;

const copyEach = (value: unknown): GenerationRecord[] =>
  (Array.isArray(value) ? value : []).map((item: unknown) => ({ ...(item as GenerationRecord) }));

const asObject = (value: unknown): GenerationRecord | null =>
  value && typeof value === 'object' ? (value as GenerationRecord) : null;

const WRAPPER_KEYS = ['result', 'data', 'crew', 'generation_result'] as const;

/** A crew nested under a common wrapper key (e.g. `{ result: { agents, tasks } }`). */
function fromWrapperKeys(obj: GenerationRecord): GenerationCompleteData | null {
  for (const key of WRAPPER_KEYS) {
    const value = obj[key];
    if (!value || typeof value !== 'object' || Array.isArray(value)) continue;
    const nested = crewToGenerationData(value);
    if (hasMembers(nested)) return nested;
  }
  return null;
}

/** A single agent (role + goal) and/or task (description + expected_output), bare or wrapped. */
function fromSingleShapes(obj: GenerationRecord): GenerationCompleteData {
  const isAgent = typeof obj.role === 'string' && typeof obj.goal === 'string';
  const isTask = typeof obj.description === 'string' && typeof obj.expected_output === 'string';
  const wrappedAgent = asObject(obj.agent);
  const wrappedTask = asObject(obj.task);
  return {
    agents: [...(isAgent ? [{ ...obj }] : []), ...(wrappedAgent ? [{ ...wrappedAgent }] : [])],
    tasks: [...(isTask ? [{ ...obj }] : []), ...(wrappedTask ? [{ ...wrappedTask }] : [])],
  };
}

/**
 * Convert a non-streaming generation result into GenerationCompleteData.
 * Handles multiple shapes: full crew, single agent, single task, or wrapped.
 */
export function crewToGenerationData(result: unknown): GenerationCompleteData {
  if (!result || typeof result !== 'object') return { agents: [], tasks: [] };
  const obj = result as GenerationRecord;
  if (Array.isArray(obj.agents) || Array.isArray(obj.tasks)) {
    return { agents: copyEach(obj.agents), tasks: copyEach(obj.tasks) };
  }
  return fromWrapperKeys(obj) ?? fromSingleShapes(obj);
}

/** The numbered agent-then-task listing a finished generation answers with. */
export function describeGeneratedCrew(genData: GenerationCompleteData): string {
  const agentLines = genData.agents.map((agent, i) => {
    const name = (agent.name as string) || (agent.role as string) || `Agent ${i + 1}`;
    const role = (agent.role as string) || '';
    return `${i + 1}. **${name}**${role && role !== name ? ` (${role})` : ''}\n`;
  });
  const taskLines = genData.tasks.map((task, i) => {
    const name = (task.name as string) || `Task ${i + 1}`;
    const desc = (task.description as string) || '';
    return `${genData.agents.length + i + 1}. Task: **${name}**${desc ? `: ${desc.slice(0, 80)}` : ''}\n`;
  });
  return `${CREW_COMPLETE}\n\n${agentLines.join('')}${taskLines.join('')}`;
}

function generationResponse(gen: unknown): string {
  // No status text for a stream — the run-activity container shows "Generating crew…".
  if (typeof gen === 'object' && gen !== null && 'type' in gen && gen.type === 'streaming') return '';
  const genData = crewToGenerationData(gen);
  return hasMembers(genData) ? describeGeneratedCrew(genData) : CREW_COMPLETE;
}

/** A listing (several matches), or the single item a load resolved to. */
function listOrLoaded(gen: unknown, list: { type: string; key: string }, fallbacks: [string, string]): string {
  const rec = gen as GenerationRecord;
  const isList = rec.type === list.type && Array.isArray(rec[list.key]);
  return (rec.message as string) || (isList ? fallbacks[0] : fallbacks[1]);
}

function messageResponse(gen: unknown): string {
  const msg = (gen as GenerationRecord).message;
  if (typeof msg === 'string') return msg;
  if (msg && typeof msg === 'object') return JSON.stringify(msg);
  return PROCESSED;
}

function conversationalResponse(gen: unknown): string {
  if (gen && typeof gen === 'object' && 'message' in gen) return (gen as GenerationRecord).message as string;
  return HELP_FALLBACK;
}

type Responder = (gen: unknown) => string;

// A Map, not an object literal: an intent the backend adds later must miss
// (generic answer), never hit an Object.prototype member.
const RESPONDERS = new Map<EffectiveIntent, Responder>([
  ...GENERATE_INTENTS.map((intent): [EffectiveIntent, Responder] => [intent, generationResponse]),
  ...MESSAGE_INTENTS.map((intent): [EffectiveIntent, Responder] => [intent, messageResponse]),
  ['catalog_list', (gen) => (gen as CatalogListResult).message],
  ['flow_list', (gen) => (gen as FlowListResult).message],
  [
    'catalog_load',
    (gen) => listOrLoaded(gen, { type: 'catalog_list', key: 'plans' }, ['Multiple matches found.', 'Plan loaded.']),
  ],
  [
    'flow_load',
    (gen) => listOrLoaded(gen, { type: 'flow_list', key: 'flows' }, ['Multiple flows found.', 'Flow loaded.']),
  ],
]);

/** The assistant text a dispatch answers with. */
export function getAssistantResponse(result: DispatchResult): string {
  const { generation_result } = result;
  const intent = effectiveIntent(result);
  // A routed miss says its own piece — "nothing published matches this" — and
  // the card beside it offers the build. Never a silent fall-through.
  if (intent === 'catalog_no_match') {
    return (generation_result as CatalogNoMatchResult | null)?.message ?? '';
  }
  if (intent === 'unknown' || intent === 'conversation') return conversationalResponse(generation_result);
  if (!generation_result) return NOT_GENERATED;
  const respond = RESPONDERS.get(intent);
  return respond ? respond(generation_result) : PROCESSED;
}

type ResultTyper = (gen: GenerationRecord) => string;
const always = (type: string): ResultTyper => () => type;

const RESULT_TYPES = new Map<EffectiveIntent, ResultTyper>([
  ['catalog_no_match', always('catalog_no_match')],
  // A non-streaming crew shows the "Run crew" button.
  ...GENERATE_INTENTS.map((intent): [EffectiveIntent, ResultTyper] => [
    intent,
    (gen) => (gen.type === 'streaming' ? 'streaming' : 'generation_complete'),
  ]),
  ['catalog_list', always('catalog_list')],
  ['catalog_load', (gen) => (gen.type === 'catalog_list' ? 'catalog_list' : 'catalog_load')],
  ['flow_list', always('flow_list')],
  ['flow_load', (gen) => (gen.type === 'flow_list' ? 'flow_list' : 'flow_load')],
  ['execute_crew', always('execute_crew')],
  ['execute_flow', always('execute_flow')],
  ['catalog_help', always('help')],
]);

/** The result type the assistant bubble renders for a dispatch (undefined: plain text). */
export function getResultType(result: DispatchResult): string | undefined {
  const { generation_result } = result;
  if (!generation_result) return undefined;
  return RESULT_TYPES.get(effectiveIntent(result))?.(generation_result as GenerationRecord);
}
