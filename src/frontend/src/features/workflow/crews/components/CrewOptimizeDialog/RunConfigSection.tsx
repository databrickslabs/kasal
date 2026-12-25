import React from 'react';
import { Box } from '@mui/material';
import JudgePicker from '../JudgePicker';
import CrewLabelsFields from '../CrewLabelsFields';
import type { BuiltinJudgesState } from '../../hooks/useBuiltinJudges';
import type { CrewLabelsState } from '../../hooks/useCrewLabels';
import AlignmentAlerts from './AlignmentAlerts';
import JudgeCriteriaForm from './JudgeCriteriaForm';
import RunConfigFields, { RunConfigValues } from './RunConfigFields';
import StartOptimizationBar from './StartOptimizationBar';
import type { CrewJudges } from './useCrewJudges';
import type { JudgeEditor } from './useJudgeEditor';

interface RunConfigSectionProps {
  embedded: boolean;
  optimizerLabelId: string;
  judgeLabelId: string;
  crewId: string | null;
  models: string[];
  config: RunConfigValues;
  judges: CrewJudges;
  editor: JudgeEditor;
  labels: CrewLabelsState;
  builtin: BuiltinJudgesState;
  starting: boolean;
  hasActiveRun: boolean;
  onStart: () => Promise<void>;
}

/** The "Run configuration" block: run settings, judges, labels, and the start action. */
const RunConfigSection: React.FC<RunConfigSectionProps> = ({
  embedded,
  optimizerLabelId,
  judgeLabelId,
  crewId,
  models,
  config,
  judges,
  editor,
  labels,
  builtin,
  starting,
  hasActiveRun,
  onStart,
}) => (
  <Box>
    <RunConfigFields
      embedded={embedded}
      optimizerLabelId={optimizerLabelId}
      judgeLabelId={judgeLabelId}
      models={models}
      config={config}
    />

    {/* Judges: the registry's and MLflow's built-ins */}
    <JudgePicker
      judgeRegistry={judges.judgeRegistry}
      assignedJudges={judges.assignedJudges}
      libraryJudges={judges.libraryJudges}
      aligning={judges.aligning}
      showJudgeForm={judges.showJudgeForm}
      onToggleJudgeForm={judges.toggleJudgeForm}
      onEdit={editor.openEditJudge}
      onUnassign={(fullName) => void judges.handleUnassignJudge(fullName)}
      onAlign={(judge) => void judges.handleAlignJudge(judge)}
      onAssign={(name) => void judges.handleAssignJudge(name)}
      onDeleteLibrary={editor.setDeleteJudgeTarget}
      builtin={builtin}
    />
    <CrewLabelsFields labels={labels} />
    <AlignmentAlerts alignments={judges.alignments} onDismiss={judges.dismissAlignment} />
    {judges.showJudgeForm && (
      <JudgeCriteriaForm
        judgeName={judges.judgeName}
        setJudgeName={judges.setJudgeName}
        judgeCriteria={judges.judgeCriteria}
        setJudgeCriteria={judges.setJudgeCriteria}
        savingJudge={judges.savingJudge}
        onCreate={judges.handleCreateJudge}
      />
    )}
    <StartOptimizationBar
      starting={starting}
      hasActiveRun={hasActiveRun}
      crewId={crewId}
      budget={config.budget}
      judgeRegistry={judges.judgeRegistry}
      onStart={onStart}
    />
  </Box>
);

export default RunConfigSection;
