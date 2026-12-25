/**
 * Stand-ins for ChatMessage's leaf children, so its tests exercise only
 * ChatMessage's routing logic. Wired into `vi.mock` by ChatMessage.testUtils.
 */
type OnCommand = { onCommand?: (c: string) => void };
type OnExecute = { onExecute?: () => void };

export function MessageContentStub({ content }: { content: string }) {
  return <div data-testid="content">{content}</div>;
}

export function AgentCardStub() {
  return <div data-testid="agent-card" />;
}

export function TaskCardStub() {
  return <div data-testid="task-card" />;
}

export function CrewListCardStub({ onCommand }: OnCommand) {
  return <button data-testid="crew-list" onClick={() => onCommand?.('/load crew x')}>crew-list</button>;
}

export function FlowListCardStub({ onCommand }: OnCommand) {
  return <button data-testid="flow-list" onClick={() => onCommand?.('/load flow x')}>flow-list</button>;
}

export function CrewDetailCardStub({ onExecute }: OnExecute) {
  return <button data-testid="crew-detail" disabled={!onExecute} onClick={() => onExecute?.()}>crew-detail</button>;
}

export function FlowDetailCardStub({ onExecute }: OnExecute) {
  return <button data-testid="flow-detail" disabled={!onExecute} onClick={() => onExecute?.()}>flow-detail</button>;
}

export function HelpCardStub({ content }: { content: string }) {
  return <div data-testid="help-card">{content}</div>;
}

export function GenieSpaceSelectorStub({ value, onChange }: { value: string; onChange: (id: string) => void }) {
  return (
    <div data-testid="genie-selector">
      {value}
      <button data-testid="genie-pick" onClick={() => onChange('space-123')}>pick</button>
    </div>
  );
}

export function CrewActionsBarStub({ messageId }: { messageId: string }) {
  return <div data-testid="crew-actions-bar">{messageId}</div>;
}

export function GenieSpacePromptStub() {
  return <div data-testid="genie-space-prompt" />;
}

export function InputVariablesPromptStub({ onSubmit }: { onSubmit?: (i: Record<string, string>) => void }) {
  return <button data-testid="input-vars-prompt" onClick={() => onSubmit?.({ topic: 'AI' })}>vars</button>;
}

export function A2UIRendererStub({ payload }: { payload: { surfaceKind?: string } }) {
  return <div data-testid="a2ui-renderer">{payload?.surfaceKind}</div>;
}
