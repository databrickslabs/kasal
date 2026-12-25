// The publish dialog's rules, without React: what a new publication defaults
// to, what an external name may be, and how a saved publication seeds the form.
import type {
  PublicationProtocol,
  PublicationResponse,
  PublishableEntity,
} from '../../../../../types/workflow/publication';
import {
  PublicationInputField,
  deriveCrewInputFields,
  deriveFlowInputFields,
  fieldsFromSchema,
} from './publicationInputFields';

/**
 * What a brand-new publication is exposed over.
 *
 * All three: publishing is an explicit act, and the surfaces are individually
 * untickable right there in the dialog. The alternative — defaulting to the
 * external pair, as this did before `chat` existed — meant a crew the publisher
 * wanted reachable from their own chat box arrived exposed to MCP and A2A and
 * NOT to chat, which is the opposite of what they asked for on both counts.
 */
export const DEFAULT_PROTOCOLS: PublicationProtocol[] = ['mcp', 'a2a', 'chat'];

/** The outlined box each dialog section sits in. */
export const sectionSx = { p: 2, border: 1, borderColor: 'divider', borderRadius: 3, minWidth: 0 };

/** The identifier external clients pin: lowercase, starting with a letter. */
export const EXTERNAL_NAME_PATTERN = /^[a-z][a-z0-9_]{0,63}$/;

/** A display name -> the lowercase identifier external clients will pin. */
export const toExternalName = (name: string): string =>
  name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .replace(/^([^a-z])/, 'x$1')
    .slice(0, 64);

/** The input fields the crew's or flow's own text declares. */
export const deriveInputFields = (
  entityType: PublishableEntity,
  nodes: unknown[] | undefined,
): PublicationInputField[] =>
  entityType === 'flow' ? deriveFlowInputFields(nodes ?? []) : deriveCrewInputFields(nodes ?? []);

/** The distinct crew names on a flow's canvas. */
export function flowCrewNames(nodes: unknown[] | undefined): string[] {
  const names = (nodes ?? [])
    .filter((n) => (n as { type?: string }).type === 'crewNode')
    .map((n) => {
      const data = (n as { data?: Record<string, unknown> }).data || {};
      return String(data.crewName || data.label || '');
    })
    .filter(Boolean);
  return Array.from(new Set(names));
}

export interface PublicationFormValues {
  externalName: string;
  description: string;
  protocols: PublicationProtocol[];
  conversational: boolean;
  inputFields: PublicationInputField[];
}

/** The form's starting values, from the saved publication when there is one. */
export function formFromPublication(
  publication: PublicationResponse | null,
  entityType: PublishableEntity,
  entityName: string,
  nodes: unknown[] | undefined,
): PublicationFormValues {
  return {
    // Seeding from the saved publication keeps editing from silently rewriting
    // a name external clients have already pinned.
    externalName: publication?.external_name ?? toExternalName(entityName),
    description: publication?.description ?? '',
    protocols: publication?.protocols ?? DEFAULT_PROTOCOLS,
    conversational: Boolean(publication?.conversational),
    // A publication saved before this editor existed has no schema at all, so
    // fall through to deriving one rather than showing an empty list — the
    // whole back catalogue is in that state.
    inputFields: fieldsFromSchema(publication?.input_schema) ?? deriveInputFields(entityType, nodes),
  };
}

/** The helper line under the external-name field. */
export function externalNameHelp(externalName: string, nameIsValid: boolean, published: boolean): string {
  if (externalName.length > 0 && !nameIsValid) {
    return 'Use lowercase letters, digits and underscores, starting with a letter.';
  }
  return published
    ? 'Changing this name affects clients using the current name.'
    : 'The identifier connected clients use to run this workload.';
}

/** The server's reason a publish failed, when it gave one. */
export function publishErrorMessage(e: unknown): string {
  const detail = (e as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
  return detail ?? (e instanceof Error ? e.message : 'Could not publish');
}
