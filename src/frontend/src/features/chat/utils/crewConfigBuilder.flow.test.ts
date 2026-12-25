/**
 * buildFlowConfig: turning a saved flow (nodes + edges) into the flow
 * execution config, rebuilding flow_config from the graph.
 */
import { describe, it, expect } from 'vitest';
import { buildFlowConfig } from './crewConfigBuilder';

describe('buildFlowConfig', () => {
  it('maps nodes and edges with provided values', () => {
    const config = buildFlowConfig(
      {
        id: 'flow-1',
        name: 'My Flow',
        nodes: [
          {
            id: 'n1',
            type: 'customNode',
            position: { x: 10, y: 20 },
            data: { foo: 'bar' },
          },
        ],
        edges: [
          {
            id: 'edge-1',
            source: 'n1',
            target: 'n2',
            sourceHandle: 'sh',
            targetHandle: 'th',
            data: { weight: 1 },
          },
        ],
        flow_config: { existing: 'value' },
      },
      'flow-model',
    );

    expect(config.nodes).toEqual([
      { id: 'n1', type: 'customNode', position: { x: 10, y: 20 }, data: { foo: 'bar' } },
    ]);
    expect(config.edges).toEqual([
      {
        id: 'edge-1',
        source: 'n1',
        target: 'n2',
        sourceHandle: 'sh',
        targetHandle: 'th',
        data: { weight: 1 },
      },
    ]);
    expect(config.flow_id).toBe('flow-1');
    expect(config.model).toBe('flow-model');
    expect(config.execution_type).toBe('flow');
    // flow_config is REBUILT from the nodes and edges, not passed through:
    // a saved config is only as current as the last save, and a flow whose
    // router was configured afterwards reached the backend with no routers —
    // so only its starting crew ran, while the Flow Builder (which rebuilds)
    // ran the whole graph. Same builder now, so the two cannot diverge.
    expect(config.flow_config).toMatchObject({
      existing: 'value', // anything the saved config carried is preserved
      nodes: config.nodes,
      edges: config.edges,
    });
    expect(config.flow_config).toHaveProperty('startingPoints');
    expect(config.flow_config).toHaveProperty('listeners');
  });
});

describe('buildFlowConfig — defaults', () => {
  it('applies defaults for missing node/edge fields and missing flow_config/id/model', () => {
    const config = buildFlowConfig({
      nodes: [
        {
          id: 'n1',
          // no type, position, data
        } as unknown as { id: string; type: string; data: Record<string, unknown> },
      ],
      edges: [
        {
          id: 'e1',
          source: 's',
          target: 't',
          // no sourceHandle, targetHandle, data
        },
      ],
    });

    expect(config.nodes[0].type).toBe('unknown');
    expect(config.nodes[0].position).toEqual({ x: 0, y: 0 });
    expect(config.nodes[0].data).toEqual({});
    expect(config.edges[0].sourceHandle).toBeUndefined();
    expect(config.edges[0].targetHandle).toBeUndefined();
    expect(config.edges[0].data).toEqual({});
    expect(config.flow_id).toBeUndefined();
    expect(config.model).toBeUndefined();
    expect(config.flow_config).toMatchObject({
      nodes: config.nodes,
      edges: config.edges,
    });
    expect(config.agents_yaml).toEqual({});
    expect(config.tasks_yaml).toEqual({});
    expect(config.inputs).toEqual({});
    expect(config).not.toHaveProperty('planning');
    expect(config.reasoning).toBe(false);
    expect(config.schema_detection_enabled).toBe(true);
  });
});

describe('a flow can be given inputs', () => {
  // `inputs: {}` was hardcoded here — the first of five drops in series. The
  // field existed and travelled the whole way to the engine, always empty, so
  // nothing could give a flow a value even when it tried.
  const flow = { id: 'f1', name: 'Risk Flow', nodes: [], edges: [] };

  it('carries them into the config', () => {
    expect(buildFlowConfig(flow, 'm', { region: 'DACH' }).inputs).toEqual({
      region: 'DACH',
    });
  });

  it('is still an empty object when there are none', () => {
    expect(buildFlowConfig(flow, 'm').inputs).toEqual({});
  });
});
