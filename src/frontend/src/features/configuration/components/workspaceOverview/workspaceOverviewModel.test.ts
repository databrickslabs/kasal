import { describe, it, expect } from 'vitest';
import type { MCPServerConfig } from '../../../../types/config/mcp';
import { effectiveMcpServers, embeddedSurfaceSx, mlflowFlagText } from './workspaceOverviewModel';

const server = (id: string, name: string, group_id?: string) => ({ id, name, group_id }) as unknown as MCPServerConfig;

describe('effectiveMcpServers', () => {
  it('keeps one server per name, preferring the teamspace override', () => {
    const result = effectiveMcpServers([
      server('base', 'A'),
      server('override', 'A', 'g1'),
      server('first-override', 'B', 'g1'),
      server('later-base', 'B'),
      server('only', 'C'),
    ]);
    expect(result.map((s) => s.id)).toEqual(['override', 'first-override', 'only']);
  });
});

describe('mlflowFlagText', () => {
  it('reports Unavailable without settings, else Enabled or the off text', () => {
    expect(mlflowFlagText(null, 'enabled', 'Disabled')).toBe('Unavailable');
    expect(mlflowFlagText({ enabled: true } as never, 'enabled', 'Disabled')).toBe('Enabled');
    expect(mlflowFlagText({ evaluation_enabled: false } as never, 'evaluation_enabled', 'Disabled · opt-in')).toBe('Disabled · opt-in');
  });
});

describe('embeddedSurfaceSx', () => {
  it('flattens the card only when embedded', () => {
    expect(embeddedSurfaceSx(false)).toEqual({});
    expect(embeddedSurfaceSx(true)).toMatchObject({ boxShadow: 'none', bgcolor: 'action.hover' });
  });
});
