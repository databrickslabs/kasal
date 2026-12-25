/**
 * Refine the current artifact instead of generating a brand-new crew.
 *
 * Builds a single "editor" agent + task whose input is the previous artifact
 * plus the user's instruction, then runs it through the normal execution path
 * so the revised artifact streams straight back.
 *
 * A SLIDE edit ("make the chart bigger on slide 3", "delete slide 5") is the
 * exception: it targets the latest deck in this conversation and touches only
 * that slide — the model writes ONE <section> and the rest of the deck is
 * spliced around it (utils/slideRefine). Structural edits need no model.
 */
import { useSessionStore } from '../../../../app/sessions/sessionStore';
import { useExecutionStore } from '../../store/executionStore';
import { getSessionPreview } from '../../persistence/sessionApi';
import { latestDeck, parseSlideEdit, planSlideEdit, refinerAgent } from '../../utils/slideRefine';
import { ensureDeckFence, fenceDeck, isDeck, splitSlides } from '../../utils/htmlDeck';
import type { GenerationCompleteData } from '../../types/dispatcher';
import { clipInstruction, runSlideCall } from './slideEdit';
import type { AddMessage, RunLaunchers } from './types';

export interface RefineContext {
  addMessage: AddMessage;
  doExecuteGenerated: RunLaunchers['doExecuteGenerated'];
  selectedModel: string | null | undefined;
}

type Deck = NonNullable<ReturnType<typeof latestDeck>>;

const NOTHING_TO_REFINE =
  'There is no result to refine yet. Run a crew first, then use the Refine button or `/refine <instruction>`.';

/** The activity entry that anchors a refine run under its "Refine:" message. */
function postRefineTrace(label: string, instruction: string): void {
  useSessionStore.getState().addMessage('assistant', '', {
    resultType: 'trace',
    resultData: { label, sublabel: clipInstruction(instruction), source: 'refine', kind: 'event', timestamp: Date.now() },
  });
}

/**
 * The single-pass editor crew.
 *
 * The instruction and artifact are passed as crew inputs and referenced via
 * {instruction}/{artifact} placeholders. CrewAI runs a single-pass {var}
 * interpolation over the description, so the artifact must NOT be inlined: an
 * HTML/CSS/JS artifact routinely contains brace tokens (e.g. a JS template
 * literal `${spread}` → `{spread}`) that CrewAI would otherwise read as missing
 * template variables and fail ("Template variable 'spread' not found in inputs
 * dictionary"). The substituted input values are not re-scanned, so their
 * braces are safe.
 */
export function refineCrew(model: string | null | undefined): GenerationCompleteData {
  return {
    agents: [refinerAgent(model || undefined)],
    tasks: [
      {
        id: 'refine_task',
        name: 'Refine artifact',
        agent_id: 'refiner',
        description:
          `Improve the artifact below based on this instruction.\n\n` +
          `INSTRUCTION:\n{instruction}\n\n` +
          `CURRENT ARTIFACT:\n{artifact}\n\n` +
          `Return ONLY the complete revised artifact (e.g. the full HTML document) with no commentary and no markdown code fences.`,
        expected_output: 'The complete revised artifact, ready to render.',
        tools: [],
      },
    ],
  };
}

/** What a whole-artifact refine edits: the pane's artifact (or its persisted copy), else the latest deck. */
async function findRefineArtifact(deck: Deck | null): Promise<string> {
  let artifact = useExecutionStore.getState().previewContent?.data || '';
  if (!artifact) {
    const sid = useSessionStore.getState().currentSessionId;
    if (sid) {
      const stored = await getSessionPreview(sid);
      artifact = stored?.data || '';
    }
  }
  if (!artifact && deck) artifact = deck.code;
  return artifact;
}

async function editSlide(
  plan: ReturnType<typeof planSlideEdit>,
  instruction: string,
  ctx: RefineContext,
): Promise<void> {
  ctx.addMessage('user', `Refine: ${instruction}`);
  if (plan.kind === 'instant') {
    // No model involved: the deck is re-posted with the slide moved,
    // removed or copied, open on the slide that changed.
    ctx.addMessage('assistant', fenceDeck(plan.deck));
    return;
  }
  await runSlideCall(plan, instruction, ctx.selectedModel);
}

async function refineArtifact(instruction: string, deck: Deck | null, ctx: RefineContext): Promise<void> {
  const artifact = await findRefineArtifact(deck);
  if (!artifact) {
    ctx.addMessage('assistant', NOTHING_TO_REFINE);
    return;
  }
  ctx.addMessage('user', `Refine: ${instruction}`);
  postRefineTrace('Refining artifact', instruction);
  // doExecuteGenerated runs immediately (no variable-detection dialog).
  // preservePreview keeps the current artifact + history visible so the
  // refined version is appended (scroll back to compare), not wiped.
  ctx.doExecuteGenerated(refineCrew(ctx.selectedModel), undefined, { instruction, artifact }, {
    preservePreview: true,
    // "No code fences" is right for a document and wrong for a deck, which
    // the chat only pages when it arrives fenced — put the fence back.
    ...(isDeck(artifact) ? { resultTransform: ensureDeckFence } : {}),
  });
}

/** Refine what the chat last produced, per the user's instruction. */
export async function refineInChat(instruction: string, ctx: RefineContext): Promise<void> {
  const trimmed = instruction.trim();
  if (!trimmed) return;
  const deck = latestDeck(useSessionStore.getState().messages);
  const edit = deck ? parseSlideEdit(trimmed, splitSlides(deck.code).length) : null;
  if (deck && edit) {
    await editSlide(planSlideEdit(edit, deck.code), trimmed, ctx);
    return;
  }
  await refineArtifact(trimmed, deck, ctx);
}
