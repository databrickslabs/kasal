/**
 * Stand-ins for the two panes ChatWorkspace renders (the preview panel and the
 * chat container). Each exposes the pane's callbacks as test-id buttons; the
 * values a button sends can be overridden per test through globalThis
 * (`__ccMsg`, `__crewPlan`, `__genData`, `__refineMsg`). Used by the module
 * mocks in ChatWorkspace.testUtils.ts.
 */

type Callback = (...a: unknown[]) => unknown;

function globalValue<T>(key: string): T | undefined {
  return (globalThis as Record<string, unknown>)[key] as T | undefined;
}

type PreviewPanelProps = {
  onClose: () => void;
  onToggleChat: () => void;
  onRefine?: (i: string) => void;
  onStyleChange?: (d: string) => void;
};

export function PreviewPanelStub(props: PreviewPanelProps) {
  return (
    <div data-testid="preview-panel">
      <button data-testid="preview-close" onClick={props.onClose}>x</button>
      <button data-testid="preview-toggle" onClick={props.onToggleChat}>t</button>
      <button data-testid="preview-refine" onClick={() => props.onRefine?.(globalValue<string>('__refineMsg') ?? 'make it pop')}>r</button>
      <button data-testid="preview-restyle" onClick={() => props.onStyleChange?.('{"restyled":true}')}>s</button>
    </div>
  );
}

type ChatContainerProps = { pendingRunLabel?: string } & { [handler: `on${string}`]: Callback };

export function ChatContainerStub(props: ChatContainerProps) {
  return (
    <div data-testid="chat-container">
      <button data-testid="cc-send" onClick={() => props.onSend(globalValue<string>('__ccMsg') ?? 'hello world')}>send</button>
      <button data-testid="cc-stop" onClick={() => props.onStopExecution?.()}>stop</button>
      <button data-testid="cc-exec-crew" onClick={() => props.onExecuteCrew?.(globalValue('__crewPlan') ?? { name: 'P', nodes: [], edges: [] })}>crew</button>
      <button data-testid="cc-exec-flow" onClick={() => props.onExecuteFlow?.({ name: 'F', nodes: [], edges: [] })}>flow</button>
      <button data-testid="cc-exec-gen" onClick={() => props.onExecuteGenerated?.(globalValue('__genData') ?? { agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] })}>gen</button>
      <button data-testid="cc-save" onClick={() => props.onSaveCrew?.({ agents: [{ id: 'a1' }], tasks: [{ id: 't1' }] })}>save</button>
      <button data-testid="cc-model" onClick={() => props.onModelChange?.('m2')}>model</button>
      <button data-testid="cc-submit-vars" onClick={() => props.onSubmitVariables?.('msg-1', { topic: 'AI' })}>vars</button>
      {/* Surfaces the pending-run affordance: the label only renders when armed
          for the current session, and the button drives onRunPending. */}
      <span data-testid="cc-pending-label">{props.pendingRunLabel ?? ''}</span>
      <button data-testid="cc-run-pending" onClick={() => props.onRunPending?.()}>run-pending</button>
    </div>
  );
}
