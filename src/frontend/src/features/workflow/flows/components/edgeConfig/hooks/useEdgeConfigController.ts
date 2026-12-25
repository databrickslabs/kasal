import { useState } from 'react';
import type { Edge } from 'reactflow';
import type { Schema } from '../../../../../../types/workflow/schema';
import type { EdgeConfig, EdgeFormState, UpdateEdgeForm } from '../edgeConfigTypes';
import {
  buildEdgeConfig,
  hasRemovedRoutingField,
  resolveRouterSchema,
  type EdgeEndpoints,
  type RouterSchemaSelection,
} from '../edgeConfigModel';
import { useAutoIncludeEdgeTasks, useEdgeConfigForm, useJoinLogicType } from './useEdgeConfigForm';
import { applyRouterSchemaToTask, useRouterSchemaPrefill, useRouterSchemas } from './useRouterSchemas';

interface EdgeConfigControllerOptions {
  open: boolean;
  edge: Edge | null;
  endpoints: EdgeEndpoints;
  onSave: (edgeId: string, config: EdgeConfig) => void;
  onClose: () => void;
}

interface EdgeSaveContext extends Omit<EdgeConfigControllerOptions, 'open'> {
  form: EdgeFormState;
  update: UpdateEdgeForm;
  schemaSelection: RouterSchemaSelection;
}

const saveEdgeConfig = async ({ edge, endpoints, onSave, onClose, form, update, schemaSelection }: EdgeSaveContext) => {
  if (!edge) return;
  update({ saveError: null });
  const { localSchema, schemaFields } = schemaSelection;
  if (localSchema && hasRemovedRoutingField(form.routerConditions, schemaFields)) {
    update({ saveError: 'A routing field was removed. Update the conditions before saving.' });
    return;
  }
  const config = buildEdgeConfig(form, edge.data, localSchema);
  const { finalSourceTask } = endpoints;
  if (form.logicType === 'ROUTER' && form.routerSchema && finalSourceTask && !localSchema) {
    const error = await applyRouterSchemaToTask(finalSourceTask.id, form.routerSchema);
    if (error) {
      update({ saveError: error });
      return; // keep the dialog open so the user can retry
    }
  }
  onSave(edge.id, config);
  onClose();
};

/** State, side effects and actions of the connection configuration dialog. */
export const useEdgeConfigController = ({ open, edge, endpoints, onSave, onClose }: EdgeConfigControllerOptions) => {
  const { form, update, updateHitl } = useEdgeConfigForm(edge, endpoints.sourceNode?.data?.outputContract);
  useAutoIncludeEdgeTasks(open, edge?.id, endpoints, update);
  useJoinLogicType(endpoints.isJoin, form.logicType, update);
  const { schemas, setSchemas } = useRouterSchemas(open);
  useRouterSchemaPrefill({
    open, logicType: form.logicType, routerSchema: form.routerSchema, finalSourceTaskId: endpoints.finalSourceTask?.id, update,
  });
  const [schemaCreateOpen, setSchemaCreateOpen] = useState(false);
  const schemaSelection = resolveRouterSchema(form, schemas);

  const chooseSchema = (value: string) => {
    if (value === '__create__') {
      setSchemaCreateOpen(true);
    } else if (value !== form.routerSchema) {
      // Existing conditions reference the previous schema's fields — start fresh.
      update({ routerSchema: value, routerConditions: [], isDefaultRoute: false });
    }
  };
  const handleSchemaCreated = (schema: Schema) => {
    setSchemas((prev) => [...prev.filter((s) => s.name !== schema.name), schema]);
    update({ routerSchema: schema.name, routerConditions: [], isDefaultRoute: false });
    setSchemaCreateOpen(false);
  };
  const handleSave = () => saveEdgeConfig({ edge, endpoints, onSave, onClose, form, update, schemaSelection });

  return {
    form, update, updateHitl, schemas, schemaSelection,
    schemaCreateOpen, setSchemaCreateOpen, chooseSchema, handleSchemaCreated, handleSave,
  };
};

export type EdgeConfigController = ReturnType<typeof useEdgeConfigController>;
