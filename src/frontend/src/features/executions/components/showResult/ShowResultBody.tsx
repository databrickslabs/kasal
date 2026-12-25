import React from 'react';
import { Box, DialogContent } from '@mui/material';
import OversizedBody from '../../../../shared/ui/OversizedBody';
import PreviewPanel from '../../../chat/components/Preview/PreviewPanel';
import { toSurface } from '../../../chat/utils/surfaceAdapter';
import type { Run } from '../../../../types/execution/run';
import BIArtifactsView from '../BIArtifactsView';
import { renderContent } from './renderContent';
import type { ResultRenderContext, ShowResultViewMode } from './resultRenderContext';
import type { ResultDisplayValue } from './resultText';

export interface ShowResultBodyProps {
  run?: Run;
  onClose: () => void;
  uiSurface: ReturnType<typeof toSurface>;
  viewMode: ShowResultViewMode;
  /** The HTML view is active and the result has HTML: the body loses its padding. */
  htmlView: boolean;
  resultChars: number;
  memoizedResult: ResultDisplayValue;
  ctx: ResultRenderContext;
}

/** Dialog content: the A2UI preview pane, or the rendered result, plus BI artifacts. */
export function ShowResultBody({ run, onClose, uiSurface, viewMode, htmlView, resultChars, memoizedResult, ctx }: ShowResultBodyProps) {
  return (
    <DialogContent sx={{
      px: htmlView ? 1 : 3,
      py: htmlView ? 1 : 2,
      overflow: 'auto',
      display: 'flex',
      flexDirection: 'column',
    }}>
      <Box sx={{
        px: 0,
        py: 0,
        flexGrow: 1,
        display: 'flex',
        flexDirection: 'column',
      }}>
        {/* BI-migration runs persist a dashboard surface, so the structured
            UCMV / config-gen viewers (with YAML/SQL/JSON downloads + review)
            never trigger. Surface them here from conversion_history by job_id —
            renders nothing for non-BI runs. */}
        {run?.job_id && <BIArtifactsView jobId={run.job_id} />}
        <OversizedBody size={resultChars} label="This result">
          {viewMode === 'ui' && uiSurface ? (
            // Render through the SAME chat preview pane (PreviewPanel) — not a
            // separate viewer — so the Jobs "Show result" matches the chat exactly.
            // The `.kasal-chat-root` scope and data-theme are set here because
            // the chat's own appStore only themes the chat id element.
            <Box
              className="kasal-chat-root"
              data-theme={ctx.isDarkMode ? 'dark' : 'light'}
              sx={{ flex: 1, minHeight: 320, display: 'flex' }}
            >
              <PreviewPanel
                content={{ type: 'ui', data: JSON.stringify(uiSurface), title: run?.run_name || run?.job_id || 'Result' }}
                chatCollapsed
                embedded
                onClose={onClose}
              />
            </Box>
          ) : (
            renderContent(memoizedResult, ctx)
          )}
        </OversizedBody>
      </Box>
    </DialogContent>
  );
}
