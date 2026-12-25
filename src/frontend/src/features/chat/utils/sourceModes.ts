/** Answer directly, or run a published capability. */

type SourceModeId = 'build' | 'existing';

export const SOURCE_MODES: {
  id: SourceModeId;
  label: string;
  short: string;
  hint: string;
}[] = [
  {
    id: 'build',
    label: 'Build new',
    short: 'Build new',
    hint: 'Create a crew for this question and run it',
  },
  {
    id: 'existing',
    label: 'Use existing',
    short: 'Use existing',
    hint: 'Run a crew or flow already published to chat',
  },
];
