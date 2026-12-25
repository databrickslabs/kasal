import type { YamlEntries } from './crewConfigShared';

/**
 * What a chat run hands a SAVED crew beyond its own text: the answer it works
 * from, the conversation it continues, and the inputs its tasks never mention.
 * Each goes onto the FIRST task's description for THIS RUN ONLY — it is where
 * the run enters, and later tasks receive its output as context.
 */

/**
 * Input keys that are run machinery, not values the crew author declared.
 *
 * They ride in `inputs` because that is the channel the backend reads, but they
 * are not things the user typed and must never be echoed back into a task
 * description as "Inputs for this run" — `user_request` in particular is already
 * the prompt the run exists to answer.
 */
export const MACHINERY_INPUTS = new Set([
  'user_request',
  'prompt',
  'run_name',
  // Handed to the crew by attachReferencedAnswer, as a labelled block rather
  // than a one-line "input" — it is a document, often thousands of characters.
  'referenced_answer',
  // Likewise attachConversation: the recent transcript for a crew that holds a
  // conversation.
  'conversation',
]);

/** Append a block to the first task's description; a crew with no tasks is left alone. */
function appendToFirstTask(tasks_yaml: YamlEntries, block: string): void {
  const taskKeys = Object.keys(tasks_yaml);
  if (taskKeys.length === 0) return;
  const first = tasks_yaml[taskKeys[0]];
  first.description = `${String(first.description ?? '').trim()}\n\n${block}`;
}

/**
 * Give the crew the earlier answer this run works FROM.
 *
 * "Turn this into a deck" names something — the summary already on screen — and
 * a crew that starts from nothing will go and re-derive it. On a workspace whose
 * memory pool is dominated by one topic, what it re-derives is that topic, which
 * is how a request about one subject comes back about another.
 *
 * Its own labelled block rather than a line in the inputs list: this is a
 * document, not a variable, and it reads as source material only if it is
 * presented as source material.
 */
export function attachReferencedAnswer(tasks_yaml: YamlEntries, inputs?: Record<string, string>): void {
  const referenced = String(inputs?.referenced_answer ?? '').trim();
  if (!referenced) return;
  appendToFirstTask(
    tasks_yaml,
    `Work from the following, which the user is referring to. It is the ` +
      `material for this run — do not go and gather it again:\n\n${referenced}`,
  );
}

/**
 * A crew that holds a conversation is SHOWN the conversation.
 *
 * A flow carries its own state from turn to turn; a crew has none — every turn
 * is a fresh run. So the router hands a conversational crew the recent
 * transcript (the same window it just read itself) in `inputs.conversation`,
 * and this puts it in front of the first task as context: what was asked and
 * answered before, so "now do the same for Germany" means something. Context,
 * not the request — the request is the task's own USER REQUEST block.
 */
export function attachConversation(tasks_yaml: YamlEntries, inputs?: Record<string, string>): void {
  const conversation = String(inputs?.conversation ?? '').trim();
  if (!conversation) return;
  appendToFirstTask(
    tasks_yaml,
    `This run continues a conversation. The recent turns, oldest first — the ` +
      `current request refers to them, so read it in their light and do not ` +
      `redo work they already contain:\n\n${conversation}`,
  );
}

/**
 * Make an input the crew never mentions reach the run anyway.
 *
 * Interpolation only replaces `{placeholders}` that are actually written into an
 * agent's or task's text. So a capability published with a declared `topic`,
 * whose tasks say only "collect current news", takes the value the user gave,
 * substitutes it nowhere, and answers about whatever its memory last saw. The
 * user supplied a value and it changed nothing — the invisible failure this
 * whole feature is built to avoid.
 *
 * Rather than rewrite the saved crew — which would make `{topic}` leak literally
 * into every canvas, MCP and scheduled run that does not supply one — the values
 * are appended to the first task's description for this run only.
 *
 * Only inputs with no placeholder anywhere are appended: one that IS referenced
 * is already in the text, and repeating it reads as emphasis the author did not
 * write.
 */
export function attachUnreferencedInputs(tasks_yaml: YamlEntries, inputs?: Record<string, string>): void {
  const entries = Object.entries(inputs || {}).filter(
    ([name, value]) => !MACHINERY_INPUTS.has(name) && String(value ?? '').trim().length > 0,
  );
  if (entries.length === 0) return;

  const allText = JSON.stringify(tasks_yaml);
  const unreferenced = entries.filter(([name]) => !allText.includes(`{${name}}`));
  if (unreferenced.length === 0) return;

  const lines = unreferenced.map(([name, value]) => `- ${name}: ${value}`).join('\n');
  appendToFirstTask(
    tasks_yaml,
    `Inputs for this run — use them, and prefer them over anything recalled ` +
      `from memory:\n${lines}`,
  );
}

/** All three, in the order the first task reads them: source, conversation, inputs. */
export function attachRunInputs(tasks_yaml: YamlEntries, inputs?: Record<string, string>): void {
  attachReferencedAnswer(tasks_yaml, inputs);
  attachConversation(tasks_yaml, inputs);
  attachUnreferencedInputs(tasks_yaml, inputs);
}
