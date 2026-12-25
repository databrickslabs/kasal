import React from 'react';
import type { GenerationCompleteData } from '../../../types/dispatcher';
import { useAppStore } from '../../../store/appStore';
import { normalizeGenerationData, hasGenieTool, groupTasksUnderAgents } from './generationData';
import { useGenieSelection } from './useGenieSelection';
import { useSaveCrew } from './useSaveCrew';
import { GenerationHeader } from './GenerationHeader';
import { GenerationCrewBody } from './GenerationCrewBody';
import { GenieRunPanel } from './GenieRunPanel';

/** Sub-component for the generation_complete card with optional Genie Space selector.
 *  Exported so the ChatContainer can mount it inside the run-activity container. */
export const GenerationCompleteCard: React.FC<{
  data: GenerationCompleteData;
  messageId: string;
  onExecute?: (data: GenerationCompleteData, spaceId?: string) => void;
  onSaveCrew?: (data: GenerationCompleteData, opts?: { overwrite?: boolean; spaceId?: string }) => Promise<{ id: string; name: string }>;
}> = ({ data, messageId, onExecute, onSaveCrew }) => {
  const { agents, tasks } = normalizeGenerationData(data);
  const toolNameMap = useAppStore((s) => s.toolNameMap);
  const { selectedSpaceId, setSelectedSpaceId, ran, setRan, persistGenie } = useGenieSelection(messageId, data);
  const { saveState, savedName, canSave, handleSave } = useSaveCrew({
    data,
    onSaveCrew,
    selectedSpaceId,
    hasItems: agents.length > 0 || tasks.length > 0,
  });

  const showGenieSelector = hasGenieTool(agents, tasks, toolNameMap);
  const { groups, orphanTasks } = groupTasksUnderAgents(agents, tasks);

  return (
    <div className="mt-3 space-y-3">
      <GenerationHeader
        agentCount={agents.length}
        taskCount={tasks.length}
        canSave={canSave}
        saveState={saveState}
        savedName={savedName}
        onSave={handleSave}
      />

      {/* Crew: each agent with its assigned task(s) nested beneath it */}
      <GenerationCrewBody
        groups={groups}
        orphanTasks={orphanTasks}
        agentCount={agents.length}
        toolNameMap={toolNameMap}
      />

      {showGenieSelector && onExecute && (
        <GenieRunPanel
          selectedSpaceId={selectedSpaceId}
          ran={ran}
          onSelectSpace={(v) => {
            setSelectedSpaceId(v);
            persistGenie({ spaceId: v });
          }}
          onRun={() => {
            // Button is disabled until a space is chosen and after it runs,
            // so a fired click always has a space and hasn't run yet.
            setRan(true);
            persistGenie({ ran: true });
            onExecute(data, selectedSpaceId);
          }}
        />
      )}
    </div>
  );
};
