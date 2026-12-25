import { describe, it, expect } from 'vitest';
import type { DatabricksConfig } from '../../../../api/databricks/DatabricksService';
import { MemoryBackendType } from '../../../../types/config/memoryBackend';
import {
  DEFAULT_DATABRICKS_CONFIG,
  knowledgeSwitchTooltip,
  knowledgeToolWanted,
  missingRequiredFields,
  volumeSegments
} from './databricksConfigModel';

const config = (patch: Partial<DatabricksConfig>): DatabricksConfig => ({ ...DEFAULT_DATABRICKS_CONFIG, ...patch });

describe('missingRequiredFields', () => {
  it('lists blank connection fields of an enabled, self-managed config', () => {
    expect(missingRequiredFields(config({ enabled: true, warehouse_id: ' ', catalog: 'c' }))).toEqual(['Warehouse ID', 'Schema']);
  });

  it('asks for nothing while disabled or installation-managed', () => {
    expect(missingRequiredFields(config({ enabled: false }))).toEqual([]);
    expect(missingRequiredFields(config({ enabled: true, installation_managed: true }))).toEqual([]);
  });
});

describe('knowledgeToolWanted', () => {
  it('needs Databricks, a knowledge volume or Lakebase, and a capable memory backend', () => {
    expect(knowledgeToolWanted(config({ enabled: true, knowledge_volume_enabled: true }), true)).toBe(true);
    expect(knowledgeToolWanted(config({ enabled: true, lakebase_managed: true }), true)).toBe(true);
    expect(knowledgeToolWanted(config({ enabled: true, knowledge_volume_enabled: true }), false)).toBe(false);
    expect(knowledgeToolWanted(config({ enabled: false, knowledge_volume_enabled: true }), true)).toBe(false);
  });
});

describe('knowledgeSwitchTooltip', () => {
  it('is empty once a knowledge-capable backend exists', () => {
    expect(knowledgeSwitchTooltip(true, MemoryBackendType.DEFAULT)).toBe('');
  });

  it('explains the default backend and the missing Lakebase backend', () => {
    expect(knowledgeSwitchTooltip(false, MemoryBackendType.DEFAULT)).toBe(
      'Knowledge sources require a Lakebase memory backend. The default (ChromaDB) backend does not support knowledge sources.',
    );
    expect(knowledgeSwitchTooltip(false, null)).toBe(
      'Knowledge sources require a Lakebase memory backend. Configure and initialize a Lakebase memory backend first.',
    );
  });
});

describe('volumeSegments', () => {
  it('turns a dotted volume name into path segments', () => {
    expect(volumeSegments('main.default.knowledge')).toBe('main/default/knowledge');
  });
});
