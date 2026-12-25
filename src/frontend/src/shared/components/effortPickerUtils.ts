import { EFFORT_LABELS, EffortTier } from '../../types/workflow/effort';

export function effortChoices(models: EffortModel[]): EffortTier[] {
  const supported = new Set(models.flatMap(m => m.allowed_efforts ?? []));
  // Manual thinking and models without native depth still have runtime tiers.
  if (!supported.size || models.some(m => m.thinking_mode === 'manual')) {
    ['low', 'medium', 'high'].forEach(t => supported.add(t));
  }
  return (Object.keys(EFFORT_LABELS) as EffortTier[]).filter(t => supported.has(t));
}

export interface EffortModel {
  name?: string;
  allowed_efforts?: string[];
  thinking_mode?: 'manual' | 'adaptive' | null;
}
