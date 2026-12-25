import { parseRunConfig, runConfiguration, runEntities } from '../utils/runConfiguration';
import type { Run } from '../../../../types/execution/run';
import { asRecord } from '../../../../utils/jsonRecords';

/** Read the saved execution configuration, never the current canvas's settings. */
export function runUsedMemory(run: Run): boolean {
  const config = runConfiguration(run);
  const inputs = parseRunConfig(config.inputs);
  if (config.disable_memory === true || inputs.disable_memory === true || config.memory === false) return false;
  if (config.memory === true || inputs.memory === true) return true;
  const agents = runEntities(config.agents_yaml, run.agents_yaml);
  return Object.values(agents).some(agent => asRecord(agent).memory === true || asRecord(agent).memory === 'true');
}
