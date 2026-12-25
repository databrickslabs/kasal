

/**
 * Whether the preview pane should show the in-progress skeleton: the viewed
 * session has a run underway (`runActive`) and no deliverable has rendered yet
 * (`hasPreview` is false). Once the first A2UI document arrives, `hasPreview`
 * flips true and the real {@link PreviewPanel} takes over (and shows the same
 * timeline collapsed above the result).
 *
 * Extracted as a pure predicate so the visibility rule is unit-testable without
 * mounting the whole ChatWorkspace.
 */
export function shouldShowPreviewSkeleton(args: { runActive: boolean; hasPreview: boolean }): boolean {
  return args.runActive && !args.hasPreview;
}
