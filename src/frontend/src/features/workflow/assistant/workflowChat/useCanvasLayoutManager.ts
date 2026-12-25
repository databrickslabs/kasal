import { useEffect, useRef } from 'react';
import { CanvasLayoutManager } from '../../canvas/lib/CanvasLayoutManager';
import { useUILayoutState } from '../../../../store/uiLayout';

/** Places generated nodes clear of the panels, kept in step with the UI layout and window size. */
export function useCanvasLayoutManager(isVisible: boolean) {
  const uiLayoutState = useUILayoutState();
  const layoutManagerRef = useRef<CanvasLayoutManager>(
    new CanvasLayoutManager({
      margin: 20,
      minNodeSpacing: 50,
      defaultUIState: {
        chatPanelVisible: isVisible,
        chatPanelCollapsed: false,
        chatPanelWidth: 450,
      }
    })
  );

  useEffect(() => {
    layoutManagerRef.current.updateUIState({
      ...uiLayoutState,
      chatPanelVisible: isVisible,
    });
  }, [isVisible, uiLayoutState]);

  useEffect(() => {
    const handleResize = () => {
      if (typeof window !== 'undefined') {
        layoutManagerRef.current.updateScreenDimensions(window.innerWidth, window.innerHeight);
      }
    };

    if (typeof window !== 'undefined') {
      window.addEventListener('resize', handleResize);

      (window as unknown as Record<string, unknown>).debugCanvasLayout = () => {
        const debug = layoutManagerRef.current.getLayoutDebugInfo();
        return debug;
      };

      return () => {
        window.removeEventListener('resize', handleResize);
        delete (window as unknown as Record<string, unknown>).debugCanvasLayout;
      };
    }
  }, []);

  return layoutManagerRef;
}
