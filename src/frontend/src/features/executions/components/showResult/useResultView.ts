import { useEffect, useRef, useState } from 'react';
import type { toSurface } from '../../../chat/utils/surfaceAdapter';
import type { ResultValue } from '../../../../types/execution/result';
import type { ShowResultViewMode } from './resultRenderContext';
import { defaultViewMode } from './viewMode';

interface UseResultViewArgs {
  open: boolean;
  result: Record<string, ResultValue>;
  uiSurface: ReturnType<typeof toSurface>;
  checkVolume: () => Promise<void>;
}

/** Which view the dialog shows, whether it is fullscreen, and the open-time defaults. */
export function useResultView({ open, result, uiSurface, checkVolume }: UseResultViewArgs) {
  const [viewMode, setViewMode] = useState<ShowResultViewMode>('code');
  // Results open full screen by default; the toggle shrinks to a dialog.
  const [isFullscreen, setIsFullscreen] = useState(true);
  // Track if the dialog has been opened at least once
  const hasOpenedRef = useRef(false);

  // Update the hasOpened ref when dialog opens and set view mode based on content
  useEffect(() => {
    if (open) {
      hasOpenedRef.current = true;
      // The dialog stays mounted across open/close (keepMounted), so re-apply
      // the full-screen default on every open.
      setIsFullscreen(true);
      if (result) {
        setViewMode(defaultViewMode(result, !!uiSurface));

        // Check for Databricks volume information from configuration
        checkVolume();
      }
    }
  }, [open, result, uiSurface, checkVolume]);

  // Fullscreen toggle — uses the Dialog's own fullScreen mode (CSS) instead of
  // the browser Fullscreen API, which is blocked inside the Databricks Apps
  // iframe and silently did nothing there.
  const toggleFullscreen = () => {
    setIsFullscreen((prev) => !prev);
  };

  return { viewMode, setViewMode, isFullscreen, toggleFullscreen, hasOpenedRef };
}
