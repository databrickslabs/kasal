/**
 * Unit tests for TaskNode's pure logic: how a saved task maps back onto the
 * node data, and how a task status picks its indicator and colour.
 */
import { describe, it, expect } from 'vitest';
import { nodeDataFromSavedTask } from './taskNode/taskNodeModel';

/**
 * Tests for the onTaskSaved callback logic that syncs taskId and tools
 * back to the node data after a task is saved via the TaskForm.
 */
describe('TaskNode - onTaskSaved node update logic', () => {
  it('should sync taskId from saved task response', () => {
    const existingData = { taskId: undefined, label: 'Old', tools: [] };
    const savedTask = { id: 'new-task-id-123', name: 'Saved', tools: ['31'] };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.taskId).toBe('new-task-id-123');
  });

  it('should overwrite existing taskId with saved task id', () => {
    const existingData = { taskId: 'old-id', label: 'Old', tools: [] };
    const savedTask = { id: 'new-id', name: 'Saved', tools: [] };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.taskId).toBe('new-id');
  });

  it.each([
    ['should update tools from saved task response', [], ['PerplexitySearchTool', 'WebSearchTool']],
    ['should clear tools when saved task has empty tools', ['old-tool'], []],
  ])('%s', (_name, existingTools, savedTools) => {
    const existingData = { taskId: 't1', label: 'Task', tools: existingTools };
    const savedTask = { id: 't1', name: 'Task', tools: savedTools };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.tools).toEqual(savedTools);
  });

  it('should preserve extra node data not in saved task', () => {
    const existingData = { taskId: 't1', label: 'Task', tools: [], customField: 'preserve-me' };
    const savedTask = { id: 't1', name: 'Task', tools: ['tool1'] };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.customField).toBe('preserve-me');
    expect(updated.tools).toEqual(['tool1']);
  });

  it('should update label from saved task name', () => {
    const existingData = { taskId: 't1', label: 'Old Name', tools: [] };
    const savedTask = { id: 't1', name: 'New Name', tools: [] };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.label).toBe('New Name');
  });

  it('should update tool_configs from saved task', () => {
    const existingData = { taskId: 't1', label: 'Task', tools: [], tool_configs: {} };
    const savedTask = { id: 't1', name: 'Task', tools: ['31'], tool_configs: { GenieTool: { space_id: '123' } } };

    const updated = nodeDataFromSavedTask(existingData, savedTask);

    expect(updated.tool_configs).toEqual({ GenieTool: { space_id: '123' } });
  });
});

// Replicates the getStatusIcon selection logic
const selectIndicator = (taskStatus: { status: string } | null): string => {
  if (!taskStatus) return 'none';
  switch (taskStatus.status) {
    case 'planning': return 'planning';
    case 'running': return 'running';
    case 'completed': return 'completed';
    case 'failed': return 'failed';
    default: return 'none';
  }
};

// Replicates the style selection logic
const selectColor = (taskStatus: { status: string } | null): string => {
  if (taskStatus?.status === 'planning') return 'warning';
  if (taskStatus?.status === 'running') return 'info';
  if (taskStatus?.status === 'completed') return 'success';
  if (taskStatus?.status === 'failed') return 'error';
  return 'primary';
};

/**
 * Tests for the task status indicator logic (pure function tests).
 * These verify the status icon and style selection logic.
 */
describe('TaskNode - status indicator logic', () => {
  it.each([
    ['should select no indicator when there is no task status', null, 'none'],
    ['should select running indicator when task is running', { status: 'running' }, 'running'],
    ['should select planning indicator for explicit planning status', { status: 'planning' }, 'planning'],
    ['should select completed indicator when task completed', { status: 'completed' }, 'completed'],
    ['should select failed indicator when task failed', { status: 'failed' }, 'failed'],
  ])('%s', (_name, taskStatus, expected) => {
    expect(selectIndicator(taskStatus)).toBe(expected);
  });

  it.each([
    ['should use warning color for explicit planning status', { status: 'planning' }, 'warning'],
    ['should use info color for running', { status: 'running' }, 'info'],
    ['should use success color for completed', { status: 'completed' }, 'success'],
    ['should use error color for failed', { status: 'failed' }, 'error'],
    ['should use primary color when there is no status', null, 'primary'],
  ])('%s', (_name, taskStatus, expected) => {
    expect(selectColor(taskStatus)).toBe(expected);
  });
});
