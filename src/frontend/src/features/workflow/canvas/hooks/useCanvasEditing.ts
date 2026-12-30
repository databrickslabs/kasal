import { useCallback, useEffect, useRef } from 'react';
import type { Edge, EdgeChange, Node, NodeChange } from 'reactflow';
import { useBuilderCanvasStore } from '../../../../app/sessions/builderCanvasStore';
import { copySelection, pasteClip, type CanvasClip, type CanvasKind } from '../lib/canvasClipboard';
import { CanvasHistory, changesTo } from '../lib/canvasHistory';

interface CanvasEditingOptions {
  kind: CanvasKind;
  nodes: Node[];
  edges: Edge[];
  onNodesChange: (changes: NodeChange[]) => void;
  onEdgesChange: (changes: EdgeChange[]) => void;
  notify: (message: string) => void;
}

/** Shared by both canvases and kept across sessions, like any clipboard. */
let clipboard: { clip: CanvasClip; timesPasted: number } | null = null;

const select = (nodes: Node[], selected: boolean): NodeChange[] =>
  nodes.map(({ id }) => ({ type: 'select', id, selected }));

const plural = (count: number) => `${count} item${count === 1 ? '' : 's'}`;

/**
 * Undo, redo, select all, copy and paste for a canvas, to pass to `useShortcuts`.
 * Each returns false when there is nothing to do, so the browser keeps the key.
 */
export function useCanvasEditing(options: CanvasEditingOptions) {
  const { nodes, edges } = options;
  const canvasId = useBuilderCanvasStore(state => state.activeCanvasId);
  const history = useRef<CanvasHistory>();
  history.current ??= new CanvasHistory();
  // A paste ends after its rows are created, on the canvas as it is by then.
  const latest = useRef(options);
  latest.current = options;

  useEffect(() => {
    history.current?.show(canvasId, { nodes, edges }, performance.now());
  }, [canvasId, nodes, edges]);

  const step = useCallback((direction: 'undo' | 'redo') => {
    const target = history.current?.[direction](performance.now());
    if (!target) return false;
    const { onNodesChange, onEdgesChange } = latest.current;
    const changes = changesTo(latest.current, target);
    onNodesChange(changes.nodes);
    onEdgesChange(changes.edges);
    return true;
  }, []);

  const onUndo = useCallback(() => step('undo'), [step]);
  const onRedo = useCallback(() => step('redo'), [step]);

  const onSelectAll = useCallback(() => {
    if (latest.current.nodes.length === 0) return false;
    latest.current.onNodesChange(select(latest.current.nodes, true));
    return true;
  }, []);

  const onCopy = useCallback(() => {
    const groupId = useBuilderCanvasStore.getState().getActiveCanvas()?.group_id;
    const clip = copySelection(latest.current.kind, groupId, latest.current.nodes, latest.current.edges);
    if (!clip) return false;
    clipboard = { clip, timesPasted: 0 };
    latest.current.notify(`Copied ${plural(clip.nodes.length)}`);
    return true;
  }, []);

  const paste = useCallback(async (clip: CanvasClip, timesPasted: number) => {
    const store = useBuilderCanvasStore.getState();
    const { kind, notify } = latest.current;
    if (clip.kind !== kind) {
      notify(clip.kind === 'crew' ? 'Copied agents and tasks can be pasted on a crew' : 'Copied crews can be pasted on a flow');
      return;
    }
    if (clip.groupId !== store.getActiveCanvas()?.group_id) {
      notify('Copied items can be pasted only in the teamspace they come from');
      return;
    }
    try {
      const pasted = await pasteClip(clip, latest.current.nodes, timesPasted);
      if (useBuilderCanvasStore.getState().activeCanvasId !== store.activeCanvasId) return;
      const { onNodesChange, onEdgesChange } = latest.current;
      history.current?.expectPaste();
      onNodesChange([
        ...select(latest.current.nodes, false),
        ...pasted.nodes.map(item => ({ type: 'add' as const, item })),
      ]);
      onEdgesChange(pasted.edges.map(item => ({ type: 'add' as const, item })));
      notify(`Pasted ${plural(pasted.nodes.length)}`);
    } catch (error) {
      console.error('Paste failed:', error);
      notify(`Paste failed: ${error instanceof Error ? error.message : 'unknown error'}`);
    }
  }, []);

  const onPaste = useCallback(() => {
    if (!clipboard) return false;
    clipboard.timesPasted += 1;
    void paste(clipboard.clip, clipboard.timesPasted);
    return true;
  }, [paste]);

  return { onUndo, onRedo, onSelectAll, onCopy, onPaste };
}
