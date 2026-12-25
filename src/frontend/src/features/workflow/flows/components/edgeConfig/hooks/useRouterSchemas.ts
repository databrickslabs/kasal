import { useEffect, useState } from 'react';
import { SchemaService } from '../../../../../../api/workflow/SchemaService';
import { TaskService } from '../../../../../../api/workflow/TaskService';
import type { Schema } from '../../../../../../types/workflow/schema';
import type { FlowLogicType, UpdateEdgeForm } from '../edgeConfigTypes';

/** Schemas for the router picker, loaded whenever the dialog opens. */
export const useRouterSchemas = (open: boolean) => {
  const [schemas, setSchemas] = useState<Schema[]>([]);
  useEffect(() => {
    if (!open) return;
    let cancelled = false;
    void SchemaService.getInstance().getSchemas().then((list) => {
      if (!cancelled) setSchemas(list);
    });
    return () => { cancelled = true; };
  }, [open]);
  return { schemas, setSchemas };
};

interface RouterSchemaPrefillOptions {
  open: boolean;
  logicType: FlowLogicType;
  routerSchema: string;
  /** Undefined when the source crew has no tasks. */
  finalSourceTaskId: string | undefined;
  update: UpdateEdgeForm;
}

/**
 * For an existing ROUTER edge without a stored schema, prefill from the source
 * crew's final task if it already declares an output schema.
 */
export const useRouterSchemaPrefill = ({ open, logicType, routerSchema, finalSourceTaskId, update }: RouterSchemaPrefillOptions) => {
  useEffect(() => {
    if (!open || logicType !== 'ROUTER' || routerSchema || finalSourceTaskId === undefined) return;
    let cancelled = false;
    void TaskService.getTask(finalSourceTaskId).then((task) => {
      const existing = task?.config?.output_pydantic;
      if (!cancelled && existing) update({ routerSchema: existing });
    });
    return () => { cancelled = true; };
  }, [open, logicType, routerSchema, finalSourceTaskId, update]);
};

/**
 * Apply the chosen schema to the source crew's final task so it produces the
 * structured output the router evaluates. Fetch-then-update preserves the
 * task's other config fields. Resolves to an error message, or null.
 */
export const applyRouterSchemaToTask = async (taskId: string, routerSchema: string): Promise<string | null> => {
  try {
    const fullTask = await TaskService.getTask(taskId);
    if (fullTask && fullTask.config?.output_pydantic !== routerSchema) {
      await TaskService.updateTask(taskId, {
        ...fullTask,
        config: { ...fullTask.config, output_pydantic: routerSchema },
      });
    }
    return null;
  } catch (e) {
    return e instanceof Error ? e.message : 'Failed to apply the schema to the source task.';
  }
};
