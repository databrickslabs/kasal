import type { MCPServerConfig } from '../../../../types/config/mcp';
import type { MLflowSettings } from '../../../../types/config/mlflow';

export interface WorkspaceInfo {
  name: string;
  description?: string;
  is_default?: boolean;
  member_count?: number;
  created_at?: string;
}

/** One entry per server name, preferring the teamspace override over the base server. */
export function effectiveMcpServers(mcpServers: readonly MCPServerConfig[]): MCPServerConfig[] {
  const byName = new Map<string, MCPServerConfig>();
  for (const s of mcpServers) {
    const existing = byName.get(s.name);
    if (!existing) {
      byName.set(s.name, s);
    } else if (!existing.group_id && s.group_id) {
      // Prefer workspace-specific override when present
      byName.set(s.name, s);
    }
  }
  return Array.from(byName.values());
}

/** "Enabled" / `offText` for one MLflow flag, or "Unavailable" when settings did not load. */
export function mlflowFlagText(
  settings: MLflowSettings | null,
  flag: 'enabled' | 'evaluation_enabled',
  offText: string,
): string {
  if (!settings) return 'Unavailable';
  return settings[flag] ? 'Enabled' : offText;
}

/** Flat surface styling for cards shown inside another settings page. */
export const embeddedSurfaceSx = (embedded: boolean) =>
  embedded ? { backgroundImage: 'none', bgcolor: 'action.hover', borderRadius: 3, boxShadow: 'none' } : {};
