import { create } from 'zustand';
import { subscribeWithSelector } from 'zustand/middleware';
import { DatabricksService } from '../api/databricks/DatabricksService';
import { MemoryBackendService } from '../api/memory/MemoryBackendService';
import { isKnowledgeCapableMemoryConfig } from '../types/config/memoryBackend';

interface KnowledgeConfigState {
  // Configuration states
  isMemoryBackendConfigured: boolean;
  isKnowledgeSourceEnabled: boolean;
  isLoading: boolean;
  lastChecked: number;
  hasCheckedOnce: boolean; // Track if we've done an initial check
  lastNotFoundTime: number; // Track when we last got a 404

  // Actions
  refreshConfiguration: () => Promise<void>;
  setMemoryBackendConfigured: (configured: boolean) => void;
  setKnowledgeSourceEnabled: (enabled: boolean) => void;
  checkConfiguration: () => Promise<void>;
}

export const useKnowledgeConfigStore = create<KnowledgeConfigState>()(
  subscribeWithSelector((set, get) => ({
    isMemoryBackendConfigured: false,
    isKnowledgeSourceEnabled: false,
    isLoading: false,
    lastChecked: 0,
    hasCheckedOnce: false,
    lastNotFoundTime: 0,

    setMemoryBackendConfigured: (configured: boolean) => {
      set({ isMemoryBackendConfigured: configured });
    },

    setKnowledgeSourceEnabled: (enabled: boolean) => {
      set({ isKnowledgeSourceEnabled: enabled });
    },

    checkConfiguration: async () => {
      const now = Date.now();
      const state = get();

      // If we've already checked and got 404s (services not configured),
      // only re-check after 5 minutes or if explicitly refreshed
      const CACHE_DURATION = 5 * 60 * 1000; // 5 minutes
      if (state.hasCheckedOnce &&
          state.lastNotFoundTime > 0 &&
          (now - state.lastNotFoundTime) < CACHE_DURATION) {
        // Skip check - we already know services aren't configured
        return;
      }

      // Avoid too frequent checks (minimum 1 second between checks)
      if (now - state.lastChecked < 1000 && !state.isLoading) {
        return;
      }

      set({ isLoading: true, lastChecked: now });

      try {
        // Check memory backend configuration. Knowledge embeddings live in
        // Lakebase pgvector, so a configured Lakebase backend enables knowledge
        // sources (Vector Search has been removed).
        const memoryConfig = await MemoryBackendService.getConfig();
        const memoryConfigured = isKnowledgeCapableMemoryConfig(memoryConfig);

        // Check Databricks knowledge source configuration
        const databricksConfig = await DatabricksService.getConfiguration();
        const knowledgeSourceEnabled = !!(
          databricksConfig?.lakebase_managed || (
            databricksConfig?.knowledge_volume_enabled &&
            databricksConfig?.knowledge_volume_path
          )
        );

        // If both services returned null (likely 404s), record this
        if (!memoryConfig && !databricksConfig) {
          set({
            isMemoryBackendConfigured: false,
            isKnowledgeSourceEnabled: false,
            isLoading: false,
            hasCheckedOnce: true,
            lastNotFoundTime: now,
          });
        } else {
          // At least one service is configured
          set({
            isMemoryBackendConfigured: memoryConfigured,
            isKnowledgeSourceEnabled: knowledgeSourceEnabled,
            isLoading: false,
            hasCheckedOnce: true,
            lastNotFoundTime: 0, // Clear the not found time
          });
        }

        // Only log if we found some configuration
        /* no-op: intentionally not logging to avoid console noise */
      } catch (error) {
        set({
          isMemoryBackendConfigured: false,
          isKnowledgeSourceEnabled: false,
          isLoading: false,
          hasCheckedOnce: true,
          lastNotFoundTime: now,
        });
      }
    },

    refreshConfiguration: async () => {
      // Force refresh by resetting lastChecked and cache
      set({ lastChecked: 0, lastNotFoundTime: 0 });
      await get().checkConfiguration();
    },
  }))
);

// The configuration is read when something first needs it, then again when a
// configuration screen saves one (the events below), and when the window regains
// focus once the last read is older than FOCUS_RECHECK_MS. There is no timer: a
// 30-second poll sent the same two GETs (/databricks/config and
// /memory-backend/configs/effective) about 120 times an hour per open session.
const FOCUS_RECHECK_MS = 5 * 60 * 1000;

let firstCheckStarted = false;

// Start the first check when the flag first changes, as before; later changes
// do not start another.
useKnowledgeConfigStore.subscribe(
  (state) => state.isMemoryBackendConfigured,
  () => {
    if (!firstCheckStarted) {
      firstCheckStarted = true;
      useKnowledgeConfigStore.getState().checkConfiguration();
    }
  }
);

// Global event listeners for configuration changes
if (typeof window !== 'undefined') {
  // Listen for custom events when configuration changes
  window.addEventListener('databricks-config-updated', () => {
    useKnowledgeConfigStore.getState().refreshConfiguration();
  });

  window.addEventListener('memory-backend-updated', () => {
    useKnowledgeConfigStore.getState().refreshConfiguration();
  });

  // Listen for focus events to refresh when user comes back to the tab
  window.addEventListener('focus', () => {
    const { lastChecked } = useKnowledgeConfigStore.getState();
    if (Date.now() - lastChecked >= FOCUS_RECHECK_MS) {
      useKnowledgeConfigStore.getState().checkConfiguration();
    }
  });
}
