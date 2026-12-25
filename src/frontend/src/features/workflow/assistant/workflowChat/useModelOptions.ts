import { useMemo } from 'react';
import { useBuilderModels } from '../../../../hooks/global/useEnabledModels';
import { buildModelLabels } from '../../../../utils/modelDisplay';

const noopSetModel = () => undefined;

/** The models the composer offers, with labels that tell them apart. */
export function useModelOptions(selectedModel: string, setSelectedModel?: (model: string) => void) {
  // The shared, live enabled-model list: updates in place when an admin
  // changes models (here or in another tab); a disabled pick falls back.
  const { models, loadingModels: isLoadingModels } = useBuilderModels(selectedModel, setSelectedModel ?? noopSetModel);
  // Built over the whole set so colliding labels fall back to raw names —
  // three "GPT-5" rows you can't tell apart is worse than three long ids.
  const modelLabels = useMemo(() => buildModelLabels(models), [models]);
  return { models, isLoadingModels, modelLabels };
}

export type ModelOptions = ReturnType<typeof useModelOptions>;
