import React from 'react';
import { Box, Button, DialogActions, DialogContent, DialogTitle, Divider, TextField } from '@mui/material';
import { Edge, Node } from 'reactflow';
import SchemaDialog from '../../../configuration/schemas/components/SchemaDialog';
import BuilderNodeEditor from '../../assistant/components/BuilderNodeEditor';
import FlowStateSection from './FlowStateSection';
import EdgeTaskLists from './edgeConfig/EdgeTaskLists';
import LogicTypeSelect from './edgeConfig/LogicTypeSelect';
import RouterSection from './edgeConfig/RouterSection';
import HumanApprovalSection from './edgeConfig/HumanApprovalSection';
import { isSaveBlocked, resolveEdgeEndpoints } from './edgeConfig/edgeConfigModel';
import { useEdgeConfigController } from './edgeConfig/hooks/useEdgeConfigController';
import type { AggregatedSourceTasks, EdgeConfig } from './edgeConfig/edgeConfigTypes';

export type { FlowLogicType, StateMapping, HITLConfig, EdgeConfig } from './edgeConfig/edgeConfigTypes';

interface EdgeConfigDialogProps {
  open: boolean;
  onClose: () => void;
  edge: Edge | null;
  nodes: Node[];  // Pass nodes as prop instead of using useReactFlow
  onSave: (edgeId: string, config: EdgeConfig) => void;
  aggregatedSourceTasks?: AggregatedSourceTasks[];  // Tasks from all source crews
  flowStateVariables?: string[];  // State variables from other edges in the flow
}

const EdgeConfigDialog: React.FC<EdgeConfigDialogProps> = ({
  open,
  onClose,
  edge,
  nodes,
  onSave,
  aggregatedSourceTasks = []
}) => {
  const endpoints = resolveEdgeEndpoints(edge, nodes, aggregatedSourceTasks);
  const controller = useEdgeConfigController({ open, edge, endpoints, onSave, onClose });
  const { form, update } = controller;
  const { sourceNode, targetNode } = endpoints;
  const handleCancel = () => {
    onClose();
  };

  return (
    <BuilderNodeEditor open={open} kind="connection" nodeId={edge?.id || 'connection'}
      label={`${sourceNode?.data?.crewName || 'Source'} → ${targetNode?.data?.crewName || 'Target'}`} onClose={handleCancel}>
      <DialogTitle sx={{ pb: 1 }}>
        Configure Connection Logic
      </DialogTitle>
      <DialogContent sx={{ pt: 1 }}>
        <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
          <EdgeTaskLists aggregatedSourceTasks={aggregatedSourceTasks} endpoints={endpoints} />
          <Divider sx={{ my: 1 }} />
          <LogicTypeSelect value={form.logicType} isJoin={endpoints.isJoin} onChange={(logicType) => update({ logicType })} />
          <RouterSection controller={controller} edgeId={edge?.id} sourceCrewName={endpoints.sourceCrewName} />
          <HumanApprovalSection hitl={form.hitl} updateHitl={controller.updateHitl} />
          {/* Flow state is saved independently of this connection. */}
          <Box sx={{ mt: 2, pt: 2, borderTop: '1px solid', borderColor: 'divider' }}>
            <FlowStateSection />
          </Box>
          <TextField
            fullWidth multiline rows={2} size="small"
            label="Description (Optional)"
            placeholder="Describe this connection..."
            value={form.description}
            onChange={(e) => update({ description: e.target.value })}
            sx={{ mt: 2 }}
          />
        </Box>
      </DialogContent>
      <DialogActions sx={{ px: 3, py: 1.5 }}>
        <Button onClick={handleCancel} size="small">Cancel</Button>
        <Button onClick={controller.handleSave} variant="contained" size="small" disabled={isSaveBlocked(form)}>
          Save
        </Button>
      </DialogActions>
      <SchemaDialog
        open={controller.schemaCreateOpen}
        onClose={() => controller.setSchemaCreateOpen(false)}
        onSaved={controller.handleSchemaCreated}
      />
    </BuilderNodeEditor>
  );
};

export default EdgeConfigDialog;
