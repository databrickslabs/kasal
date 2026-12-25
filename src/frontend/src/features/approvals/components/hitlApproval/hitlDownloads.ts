/** Browser downloads offered by the HITL approval dialog. */
import { HITLService } from '../../../../api/execution/HITLService';

const triggerDownload = (content: string, name: string, mime = 'application/octet-stream') => {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url; a.download = name; a.click();
  URL.revokeObjectURL(url);
};

/**
 * Download the previous step's output: each view of a UCMV/Validator output as
 * its own .yml, any other JSON as step_output.json, anything else as text.
 */
export const downloadStepOutput = (raw: string): void => {
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === 'object' && 'yaml' in parsed) {
      // UCMV/Validator output — download each view as individual .yml
      const yamlDict = parsed.yaml as Record<string, string>;
      const entries = Object.entries(yamlDict);
      entries.forEach(([key, yamlContent], i) => {
        setTimeout(() => {
          triggerDownload(yamlContent, `${key}.yml`, 'text/yaml');
        }, i * 100);
      });
    } else {
      triggerDownload(JSON.stringify(parsed, null, 2), 'step_output.json', 'application/json');
    }
  } catch {
    triggerDownload(raw, 'step_output.txt', 'text/plain');
  }
};

const downloadJsonFile = (name: string, value: unknown) => {
  const blob = new Blob([JSON.stringify(value, null, 2)], {
    type: 'application/json;charset=utf-8',
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  a.click();
  URL.revokeObjectURL(url);
};

/**
 * Config-gen's extracted arrays (measures_json/mquery_json/relationships_json)
 * are STRIPPED from the gate's 'ui' payload, so to download the real JSON we
 * re-fetch the FULL approval on click (getApproval without view=ui) and save
 * each array as its own file.
 */
export const downloadExtractedConfigJson = async (approvalId: number): Promise<void> => {
  try {
    const full = await HITLService.getApproval(approvalId);
    const raw = full.previous_crew_output;
    if (!raw) return;
    const cfg = JSON.parse(raw) as Record<string, unknown>;
    const files: Array<[string, unknown]> = [
      ['measures.json', cfg.measures_json],
      ['mquery.json', cfg.mquery_json],
      ['relationships.json', cfg.relationships_json],
      ['pipeline_config.json', cfg.proposed_config],
    ];
    files
      .filter(([, v]) => v != null)
      .forEach(([name, v], i) => setTimeout(() => downloadJsonFile(name, v), i * 150));
  } catch {
    /* best-effort: the raw step-output download remains as the fallback */
  }
};
