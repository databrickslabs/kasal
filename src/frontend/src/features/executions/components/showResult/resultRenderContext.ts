import type { MutableRefObject, ReactNode } from 'react';
import type { Theme } from '@mui/material';
import type { UCMVResult } from '../UCMVResultViewer';

export type ShowResultViewMode = 'code' | 'html' | 'ui';

/**
 * 'styled' is a keyed value's markdown (themed body, external links opened in a
 * new tab); 'bare' is a whole-result string rendered without the wrapper.
 */
export type MarkdownVariant = 'styled' | 'bare';

/** Everything the result renderers need from the dialog, passed explicitly. */
export interface ResultRenderContext {
  theme: Theme;
  viewMode: ShowResultViewMode;
  isDarkMode: boolean;
  isFullscreen: boolean;
  /** The run's job id; undefined when the result is not backed by a run. */
  jobId?: string;
  onSaveUcmv: (updated: UCMVResult) => Promise<void>;
  autoSavedUcmvJobRef: MutableRefObject<string | null>;
  /**
   * Renders markdown. react-markdown lives in ShowResult.tsx, the only file
   * allowlisted for it in eslint.config.js, so the renderers receive it here.
   */
  renderMarkdown: (text: string, variant: MarkdownVariant) => ReactNode;
}
