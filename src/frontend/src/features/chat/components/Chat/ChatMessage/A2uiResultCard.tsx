import React from 'react';
import { Maximize2 } from 'lucide-react';
import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import { type Surface } from '../../../../../shared/a2ui/index';
import { useExecutionStore } from '../../../store/executionStore';
import { useSessionStore } from '../../../../../app/sessions/sessionStore';
import OversizedBody from '../../../../../shared/ui/OversizedBody';
import { downloadSurfacePdf } from '../../../utils/surfacePdf';
import A2uiSurface from '../A2uiSurface';

interface A2uiResultCardProps {
  message: ChatMessageType;
  isOpenInPane: boolean;
  surfaceChars: number;
  openedFull: boolean;
}

/**
 * Generative-UI surface composed by the backend, rendered INLINE in the chat
 * (preview pane is opt-in). Themed + drawn by the shared A2uiSurface wrapper — the
 * ONE implementation used by every host and the export. The corner "expand"
 * control opens THIS surface in the side preview pane.
 */
export const A2uiResultCard: React.FC<A2uiResultCardProps> = ({
  message,
  isOpenInPane,
  surfaceChars,
  openedFull,
}) => {
  const a2uiSurface = message.resultData as Surface;

  // While it's open in the pane, hide the inline copy — a compact note with
  // a "Show here" action (which closes the pane) stands in for it.
  if (isOpenInPane) {
    return (
      <div
        className="mt-3 flex items-center gap-2 rounded-lg px-3 py-2 text-xs"
        style={{
          backgroundColor: 'var(--bg-primary)',
          border: '1px solid var(--border-color)',
          color: 'var(--text-secondary)',
        }}
      >
        <Maximize2 size={15} className="flex-shrink-0" style={{ color: 'var(--accent)' }} />
        <span>Opened in the side panel</span>
        <button
          type="button"
          onClick={() => useExecutionStore.getState().clearPreview()}
          className="ml-auto font-medium transition-colors hover:opacity-80"
          style={{ color: 'var(--accent)' }}
        >
          Show here
        </button>
      </div>
    );
  }

  // A restyle (inline Look picker) persists onto THIS message's stored
  // surface, so it survives reload and re-renders the inline surface +
  // any preview derived from it. Also refresh the live preview slot
  // when this message is the one currently open in the pane.
  const handleRestyle = (restyled: Surface) => {
    useSessionStore.getState().updateMessage(message.id, { resultData: restyled });
    if (isOpenInPane) {
      useExecutionStore.getState().updatePreviewData(JSON.stringify(restyled));
    }
  };

  return (
    <div className="mt-3">
      <OversizedBody size={surfaceChars} label="This result" defaultExpanded={openedFull}>
        <A2uiSurface
          blendWithHost
          surface={a2uiSurface}
          onExpand={() =>
            useExecutionStore.getState().openPreviewPane(
              { type: 'ui', data: JSON.stringify(a2uiSurface) },
              message.id,
            )
          }
          // PDF rasterization is host-specific (Kasal's preflight restore), so
          // the chat host supplies it; every surface's "Download" menu then
          // offers PDF (decks also offer the shared PowerPoint export). The
          // filename tracks the surface kind (dashboard.pdf, quiz.pdf, …).
          onDownloadPdf={() => downloadSurfacePdf(a2uiSurface, a2uiSurface.surfaceKind || 'kasal-app')}
          onRestyle={handleRestyle}
        />
      </OversizedBody>
    </div>
  );
};
