import React from 'react';
import type { ChatMessage as ChatMessageType } from '../../../types/chat';
import type {
  CatalogListResult,
  CatalogLoadResult,
  FlowListResult,
  FlowLoadResult,
  GeneratedAgent,
  GeneratedTask,
  GenerationCompleteData,
} from '../../../types/dispatcher';
import type { DetectedVariable } from '../../../../../utils/variableDetector';
import OpenOnCanvasButtons from '../../Cards/OpenOnCanvasButtons';
import TruncatedResult from '../TruncatedResult';
import ApprovalCard, { ApprovalData } from '../../Cards/ApprovalCard';
import AgentCard from '../../Cards/AgentCard';
import TaskCard from '../../Cards/TaskCard';
import CrewListCard from '../../Cards/CrewListCard';
import FlowListCard from '../../Cards/FlowListCard';
import CrewDetailCard from '../../Cards/CrewDetailCard';
import FlowDetailCard from '../../Cards/FlowDetailCard';
import HelpCard from '../../Cards/HelpCard';
import InputVariablesPrompt from '../../Cards/InputVariablesPrompt';
import NoMatchPrompt from '../../Cards/NoMatchPrompt';
import GenieSpacePrompt from '../../Cards/GenieSpacePrompt';
import CrewActionsBar from '../../Cards/CrewActionsBar';
import { GenerationCompleteCard } from './GenerationCompleteCard';
import { planToGenerationData } from './generationData';
import { A2uiResultCard } from './A2uiResultCard';
import type { ChatMessageHandlers, MessageSurfaceState } from './types';

/** Result types rendered as catalog / approval cards. */
const CATALOG_TYPES = new Set<string>([
  'hitl_approval',
  'agent',
  'task',
  'catalog_list',
  'catalog_load',
  'flow_list',
  'flow_load',
]);

/** Result types rendered as run / crew-generation cards. */
const EXECUTION_TYPES = new Set<string>([
  'execute_crew',
  'execute_flow',
  'generation_complete',
  'saved_crew',
  'crew_actions',
  'genie_space_prompt',
]);

/**
 * Render the rich result card for a message. Truncated results show a loader;
 * otherwise the result type picks a card group. Types outside both groups
 * (input prompts, no-match, help, A2UI, unknown) fall through to the prompt group.
 */
export function renderRichContent(
  message: ChatMessageType,
  handlers: ChatMessageHandlers,
  surface: MessageSurfaceState,
): React.ReactNode {
  if (message.resultTruncated && message.resultData === undefined) {
    return (
      <TruncatedResult
        messageId={message.id}
        size={message.resultLength}
        onLoaded={() => surface.setOpenedFull(true)}
      />
    );
  }
  if (!message.resultType || !message.resultData) return null;
  if (CATALOG_TYPES.has(message.resultType)) return renderCatalogCard(message, handlers);
  if (EXECUTION_TYPES.has(message.resultType)) return renderExecutionCard(message, handlers);
  return renderPromptCard(message, handlers, surface);
}

function renderCatalogCard(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  switch (message.resultType) {
    case 'hitl_approval':
      return <ApprovalCard data={message.resultData as ApprovalData} messageId={message.id} />;
    case 'agent':
      return <AgentCard agent={message.resultData as GeneratedAgent} />;
    case 'task':
      return <TaskCard task={message.resultData as GeneratedTask} />;
    case 'catalog_list':
      return (
        <CrewListCard data={message.resultData as CatalogListResult} onCommand={handlers.onCommand} />
      );
    case 'catalog_load':
      return renderCatalogLoad(message);
    case 'flow_list':
      return (
        <FlowListCard data={message.resultData as FlowListResult} onCommand={handlers.onCommand} />
      );
    case 'flow_load':
      return renderFlowLoad(message, handlers);
    default:
      return null;
  }
}

function renderCatalogLoad(message: ChatMessageType): React.ReactNode {
  // Render a loaded crew with the SAME business-friendly card as a freshly
  // generated crew (agents + tasks with descriptions), not the technical
  // Process/Memory/RPM summary.
  const loadData = message.resultData as CatalogLoadResult;
  if (loadData.plan) {
    // No save bookmark + no Run button: a loaded crew is already in the
    // catalog, and it's run via the chat submit button.
    return (
      <GenerationCompleteCard data={planToGenerationData(loadData.plan)} messageId={message.id} />
    );
  }
  return <CrewDetailCard data={loadData} />;
}

function renderFlowLoad(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  const loadedFlow = (message.resultData as FlowLoadResult).flow;
  return (
    <FlowDetailCard
      data={message.resultData as FlowLoadResult}
      onExecute={loadedFlow ? () => handlers.onExecuteFlow?.(loadedFlow) : undefined}
    />
  );
}

function renderExecutionCard(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  switch (message.resultType) {
    case 'execute_crew':
      return renderExecuteCrew(message, handlers);
    case 'execute_flow':
      return renderExecuteFlow(message, handlers);
    case 'generation_complete':
      // NEW generations no longer produce these messages (steps fold into
      // the run-activity element; genie crews get a slim space prompt).
      // The card remains only for LEGACY persisted messages and for crews
      // explicitly loaded from the catalog (catalog_load above).
      return (
        <GenerationCompleteCard
          data={message.resultData as GenerationCompleteData}
          messageId={message.id}
          onExecute={handlers.onExecuteGenerated}
          onSaveCrew={handlers.onSaveCrew}
        />
      );
    case 'saved_crew':
      return renderSavedCrew(message);
    case 'crew_actions':
      return (
        <CrewActionsBar
          data={message.resultData as GenerationCompleteData}
          messageId={message.id}
          onSaveCrew={handlers.onSaveCrew}
          onSaveAnswerToCatalog={handlers.onSaveAnswerToCatalog}
          executionId={message.executionId}
          usedWorkspaceMemory={message.usedWorkspaceMemory}
        />
      );
    case 'genie_space_prompt':
      return (
        <GenieSpacePrompt
          data={message.resultData as GenerationCompleteData}
          messageId={message.id}
          onExecute={handlers.onExecuteGenerated}
        />
      );
    default:
      return null;
  }
}

function renderExecuteCrew(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  const execData = message.resultData as {
    plan?: CatalogLoadResult['plan'];
    capability?: string;
  };
  // A ROUTED run needs no card. The user asked a question in a sentence
  // and the answer is on its way; a Process / Memory / Max RPM panel is
  // configuration detail about a crew they never picked from a list. The
  // message line above ("Running X") plus the live run activity is the
  // whole story. `/run crew X` and click-to-run still get the card —
  // there the crew IS what the user selected.
  if (execData.capability) return null;
  const plan = execData.plan;
  if (!plan) return null;
  return (
    <CrewDetailCard
      data={{ type: 'catalog_load', plan, message: '' }}
      onExecute={() => handlers.onExecuteCrew?.(plan)}
    />
  );
}

function renderExecuteFlow(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  // Routed: no card, same reasoning as execute_crew above.
  const execFlowData = message.resultData as {
    flow?: FlowLoadResult['flow'];
    capability?: string;
  };
  if (execFlowData.capability) return null;
  const flow = execFlowData.flow;
  if (!flow) return null;
  return (
    <FlowDetailCard
      data={{ type: 'flow_load', flow, message: '' }}
      onExecute={() => handlers.onExecuteFlow?.(flow)}
    />
  );
}

function renderSavedCrew(message: ChatMessageType): React.ReactNode {
  // Read-only view of a crew just saved to the catalog from an answer-mode
  // conversation: shows the agents/tasks that were stored, with NO save
  // bookmark and NO Run button (onSaveCrew/onExecute omitted) — the save
  // already happened in one click. Offer to open the saved crew on either
  // builder canvas.
  const savedData = message.resultData as GenerationCompleteData & {
    savedCrewId?: string;
    savedName?: string;
  };
  return (
    <>
      <GenerationCompleteCard data={savedData} messageId={message.id} />
      <div className="px-4 my-1 max-w-3xl">
        <div className="flex items-center gap-2 flex-wrap">
          <OpenOnCanvasButtons
            data={savedData}
            savedCrewId={savedData.savedCrewId}
            savedName={savedData.savedName}
          />
        </div>
      </div>
    </>
  );
}

function renderPromptCard(
  message: ChatMessageType,
  handlers: ChatMessageHandlers,
  surface: MessageSurfaceState,
): React.ReactNode {
  switch (message.resultType) {
    case 'input_variables':
      return renderInputVariables(message, handlers);
    case 'catalog_no_match':
      return renderNoMatch(message, handlers);
    case 'help':
      return (
        <HelpCard
          content={(message.resultData as { message: string }).message || message.content}
        />
      );
    case 'a2ui':
      return (
        <A2uiResultCard
          message={message}
          isOpenInPane={surface.isOpenInPane}
          surfaceChars={surface.surfaceChars}
          openedFull={surface.openedFull}
        />
      );
    default:
      return null;
  }
}

function renderInputVariables(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  const varsData = message.resultData as { variables?: DetectedVariable[] };
  if (!varsData.variables?.length) return null;
  return (
    <InputVariablesPrompt
      variables={varsData.variables}
      messageId={message.id}
      onSubmit={(inputs) => handlers.onSubmitVariables?.(message.id, inputs)}
    />
  );
}

function renderNoMatch(message: ChatMessageType, handlers: ChatMessageHandlers): React.ReactNode {
  // Nothing published to chat matched. Nothing has run, and nothing will
  // until the user says so.
  const noMatch = message.resultData as {
    message?: string;
    reason?: string;
    build_instead?: boolean;
  };
  const onBuildInstead = handlers.onBuildInstead;
  return (
    <NoMatchPrompt
      message={noMatch.message || message.content}
      reason={noMatch.reason || 'no_match'}
      onBuildInstead={
        noMatch.build_instead && onBuildInstead
          ? () => onBuildInstead(message.id)
          : undefined
      }
    />
  );
}
