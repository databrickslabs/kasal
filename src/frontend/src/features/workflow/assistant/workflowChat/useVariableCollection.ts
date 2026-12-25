import { useState } from 'react';

/** Values for the workflow's `{variables}`, asked for one by one in the chat. */
export function useVariableCollection() {
  const [isCollectingVariables, setIsCollectingVariables] = useState(false);
  const [variablesToCollect, setVariablesToCollect] = useState<string[]>([]);
  const [collectedVariables, setCollectedVariables] = useState<Record<string, string>>({});
  const [currentVariableIndex, setCurrentVariableIndex] = useState(0);
  const [pendingExecutionType, setPendingExecutionType] = useState<'crew' | 'flow'>('crew');
  return {
    isCollectingVariables, setIsCollectingVariables,
    variablesToCollect, setVariablesToCollect,
    collectedVariables, setCollectedVariables,
    currentVariableIndex, setCurrentVariableIndex,
    pendingExecutionType, setPendingExecutionType,
  };
}

export type VariableCollection = ReturnType<typeof useVariableCollection>;

/** Whether the message being sent answers the variable currently asked for. */
export function isAnsweringVariable(variables: VariableCollection): boolean {
  return variables.isCollectingVariables
    && variables.variablesToCollect.length > 0
    && variables.currentVariableIndex < variables.variablesToCollect.length;
}
