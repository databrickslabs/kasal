/**
 * What a chat run is asked for and what it sends: the variables still missing
 * before a routed run can start, and the inputs it carries once it does.
 */
import type { RoutedRunFields } from '../../types/dispatcher';
import {
  DetectedVariable,
  detectVariablesFromNodes,
} from '../../../../utils/variableDetector';

/**
 * What the user still has to be asked for.
 *
 * Three sources, in priority order, and the order is the whole point:
 *
 * 1. `input_schema.required` when the publication has one — AUTHORITATIVE.
 *    It is the only place a human said "quarter is required, format is not";
 *    the `{placeholder}` syntax carries no optionality at all.
 * 2. otherwise every detected placeholder, all treated as required. This is not
 *    a defensive nicety: every publication that predates the schema editor has
 *    `input_schema: null`, and re-publishing is the only thing that fills it, so
 *    this is the live path for the whole back catalogue.
 * 3. minus whatever the router already bound from the user's own sentence.
 *
 * An ABSENT `required` array is not an empty one — absent means nobody has said
 * (fall back), empty means the publisher said nothing is required.
 */
export function resolveMissingVariables(
  nodes: unknown[],
  routed?: RoutedRunFields,
  detect: (nodes: unknown[]) => DetectedVariable[] = detectVariablesFromNodes,
): DetectedVariable[] {
  const bound = routed?.extractedInputs ?? {};
  const declared = routed?.inputSchema?.required;

  const required: DetectedVariable[] =
    declared === undefined
      ? detect(nodes)
      : declared.map((name) => ({ name, required: true }));

  return required.filter((v) => bound[v.name] === undefined);
}

/**
 * The inputs a routed run actually sends.
 *
 * Three sources, and each is a different KIND of thing, which is why they are
 * separate keys rather than merged into one blob:
 *   - the crew's own declared variables, bound from the prompt;
 *   - `user_request`, the sentence this run exists to answer (what memory
 *     recall queries on);
 *   - `referenced_answer`, the earlier answer this run works FROM, when the
 *     request acts on one ("turn this into a deck").
 *
 * Absent keys stay absent — an unrouted run sends exactly what it sent before.
 */
export function buildRunInputs(
  inputs?: Record<string, string>,
  request?: string,
  referencedAnswer?: string | null,
): Record<string, string> | undefined {
  if (!request && !referencedAnswer) return inputs;
  return {
    ...(inputs || {}),
    ...(request ? { user_request: request } : {}),
    ...(referencedAnswer ? { referenced_answer: referencedAnswer } : {}),
  };
}
