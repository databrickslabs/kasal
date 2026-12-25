import React, { useState } from 'react';
import type { AgentGroup, IndexedTask } from './generationData';

/** Resolve a tool identifier (ID or name) to its display name */
function resolveToolName(tool: unknown, nameMap: Record<string, string>): string {
  const key = String(tool);
  return nameMap[key] || key;
}

/**
 * Crew body: each agent with its assigned task(s) nested beneath it, then any
 * tasks with no resolvable agent (or a tasks-only crew) — never dropped.
 */
export const GenerationCrewBody: React.FC<{
  groups: AgentGroup[];
  orphanTasks: IndexedTask[];
  agentCount: number;
  toolNameMap: Record<string, string>;
}> = ({ groups, orphanTasks, agentCount, toolNameMap }) => (
  <>
    {groups.map(({ agent, agentIndex, tasks: agentTasks }) => (
      <div key={`agent-${agentIndex}`} className="space-y-2">
        <AgentRow agent={agent} index={agentIndex} toolNameMap={toolNameMap} taskCount={agentTasks.length} />
        {agentTasks.length > 0 && (
          <div className="ml-3 pl-3 space-y-2" style={{ borderLeft: '2px solid var(--border-color)' }}>
            {agentTasks.map(({ task, taskIndex }) => (
              <TaskRow key={`task-${taskIndex}`} task={task} index={taskIndex} toolNameMap={toolNameMap} />
            ))}
          </div>
        )}
      </div>
    ))}

    {orphanTasks.length > 0 && (
      <>
        <div
          className="text-[10px] font-semibold uppercase tracking-wider px-1 mt-1"
          style={{ color: 'var(--text-muted)' }}
        >
          {agentCount > 0
            ? 'Other tasks'
            : `${orphanTasks.length} Task${orphanTasks.length > 1 ? 's' : ''}`}
        </div>
        {orphanTasks.map(({ task, taskIndex }) => (
          <TaskRow key={`orphan-${taskIndex}`} task={task} index={taskIndex} toolNameMap={toolNameMap} />
        ))}
      </>
    )}
  </>
);

const Chevron: React.FC<{ open: boolean }> = ({ open }) => (
  <svg
    className="w-3.5 h-3.5 flex-shrink-0 transition-transform"
    style={{ color: 'var(--text-muted)', transform: open ? 'rotate(90deg)' : 'rotate(0deg)' }}
    fill="none"
    viewBox="0 0 24 24"
    stroke="currentColor"
    strokeWidth={2}
  >
    <path strokeLinecap="round" strokeLinejoin="round" d="M8.25 4.5l7.5 7.5-7.5 7.5" />
  </svg>
);

/** A labelled line in an expanded row ("Goal: …"). */
const DetailLine: React.FC<{ label: string; value: string }> = ({ label, value }) => (
  <div>
    <span className="text-[10px] font-semibold uppercase" style={{ color: 'var(--text-muted)' }}>{label}</span>
    <span className="text-xs" style={{ color: 'var(--text-secondary)' }}>{value}</span>
  </div>
);

/** Tool chips for an agent or task row; renders nothing when there are none. */
const ToolChips: React.FC<{ tools: unknown[]; toolNameMap: Record<string, string> }> = ({ tools, toolNameMap }) => {
  if (tools.length === 0) return null;
  return (
    <div className="flex flex-wrap gap-1 pt-1">
      {tools.map((t, j) => (
        <span key={j} className="text-[10px] px-1.5 py-0.5 rounded" style={{ backgroundColor: 'var(--bg-primary)', color: 'var(--text-muted)' }}>
          {resolveToolName(t, toolNameMap)}
        </span>
      ))}
    </div>
  );
};

const AgentRow: React.FC<{
  agent: Record<string, unknown>;
  index: number;
  toolNameMap: Record<string, string>;
  taskCount?: number;
}> = ({ agent, index, toolNameMap, taskCount }) => {
  const [open, setOpen] = useState(false);
  const name = (agent.name as string) || (agent.role as string) || `Agent ${index + 1}`;
  const role = (agent.role as string) || '';
  const goal = (agent.goal as string) || '';
  const backstory = (agent.backstory as string) || '';
  const tools = (agent.tools as string[]) || [];
  const hasDetails = Boolean(goal || backstory || tools.length > 0);

  return (
    <div
      className="rounded-xl p-3"
      style={{ backgroundColor: 'var(--bg-secondary)', border: '1px solid var(--border-color)' }}
    >
      <button
        type="button"
        onClick={() => hasDetails && setOpen((v) => !v)}
        className="flex items-center gap-2 w-full text-left"
        disabled={!hasDetails}
        style={{ cursor: hasDetails ? 'pointer' : 'default' }}
      >
        {hasDetails && <Chevron open={open} />}
        <svg className="w-4 h-4 flex-shrink-0" style={{ color: 'var(--accent)' }} fill="none" viewBox="0 0 24 24" stroke="currentColor" strokeWidth={2}>
          <path strokeLinecap="round" strokeLinejoin="round" d="M15.75 6a3.75 3.75 0 11-7.5 0 3.75 3.75 0 017.5 0zM4.501 20.118a7.5 7.5 0 0114.998 0" />
        </svg>
        <span className="flex flex-col min-w-0">
          <span className="text-sm font-semibold leading-snug" style={{ color: 'var(--text-primary)' }}>{name}</span>
          {role && role !== name && (
            <span className="text-xs leading-snug" style={{ color: 'var(--text-muted)' }}>{role}</span>
          )}
        </span>
        {taskCount != null && taskCount > 0 && (
          <span
            className="text-[10px] px-2 py-0.5 rounded-full ml-auto flex-shrink-0 self-start"
            style={{ color: 'var(--text-muted)', backgroundColor: 'var(--bg-primary)', border: '1px solid var(--border-color)' }}
          >
            {taskCount} task{taskCount > 1 ? 's' : ''}
          </span>
        )}
      </button>
      {open && (
        <div className="mt-2 ml-6 space-y-1">
          {goal && <DetailLine label="Goal: " value={goal} />}
          {backstory && <DetailLine label="Backstory: " value={backstory} />}
          <ToolChips tools={tools} toolNameMap={toolNameMap} />
        </div>
      )}
    </div>
  );
};

const TaskRow: React.FC<{
  task: Record<string, unknown>;
  index: number;
  toolNameMap: Record<string, string>;
}> = ({ task, index, toolNameMap }) => {
  const [open, setOpen] = useState(false);
  const name = (task.name as string) || `Task ${index + 1}`;
  const description = (task.description as string) || '';
  const expectedOutput = (task.expected_output as string) || '';
  const taskTools = (task.tools as string[]) || [];
  const hasDetails = Boolean(description || expectedOutput || taskTools.length > 0);

  return (
    <div
      className="rounded-xl p-3"
      style={{ backgroundColor: 'var(--bg-secondary)', border: '1px solid var(--border-color)' }}
    >
      <button
        type="button"
        onClick={() => hasDetails && setOpen((v) => !v)}
        className="flex items-center gap-2 w-full text-left"
        disabled={!hasDetails}
        style={{ cursor: hasDetails ? 'pointer' : 'default' }}
      >
        {hasDetails && <Chevron open={open} />}
        <svg className="w-4 h-4 flex-shrink-0" style={{ color: 'var(--text-muted)' }} fill="none" viewBox="0 0 24 24" stroke="currentColor" strokeWidth={2}>
          <path strokeLinecap="round" strokeLinejoin="round" d="M9 12h3.75M9 15h3.75M9 18h3.75m3 .75H18a2.25 2.25 0 002.25-2.25V6.108c0-1.135-.845-2.098-1.976-2.192a48.424 48.424 0 00-1.123-.08m-5.801 0c-.065.21-.1.433-.1.664 0 .414.336.75.75.75h4.5a.75.75 0 00.75-.75 2.25 2.25 0 00-.1-.664m-5.8 0A2.251 2.251 0 0113.5 2.25H15a2.25 2.25 0 012.15 1.586m-5.8 0c-.376.023-.75.05-1.124.08C9.095 4.01 8.25 4.973 8.25 6.108V19.5a2.25 2.25 0 002.25 2.25h.75" />
        </svg>
        <span className="text-sm font-semibold" style={{ color: 'var(--text-primary)' }}>{name}</span>
      </button>
      {open && (
        <div className="mt-2 ml-6 space-y-1">
          {description && <DetailLine label="Description: " value={description} />}
          {expectedOutput && <DetailLine label="Expected output: " value={expectedOutput} />}
          <ToolChips tools={taskTools} toolNameMap={toolNameMap} />
        </div>
      )}
    </div>
  );
};
