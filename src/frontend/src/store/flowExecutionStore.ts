import { create } from 'zustand';
import { apiClient } from '../shared/api/client';
import { isLateTimeoutError } from '../utils/lateTimeout';

interface CrewNodeState {
  // 'warning' = the run timed out while finalizing but its outputs were produced
  // (shown orange, not the red 'failed' error). See src/utils/lateTimeout.ts.
  status: 'pending' | 'running' | 'completed' | 'failed' | 'warning';
  started_at?: string;
  completed_at?: string;
  failed_at?: string;
  task_count?: number;
  completed_count?: number;
}

interface TraceData {
  id: number;
  job_id: string;
  event_type: string;
  event_context?: string;
  trace_metadata?: {
    crew_name?: string;
    agent_role?: string;
    task_id?: string;
    [key: string]: unknown;
  };
  created_at?: string;
}

interface FlowExecutionState {
  // Current flow execution job ID
  currentJobId: string | null;
  // Map of crew name to their execution state
  crewNodeStates: Map<string, CrewNodeState>;
  // Is flow execution in progress
  isExecuting: boolean;
  // Overall flow completion status — used as fallback when no per-crew traces arrived
  flowStatus: 'idle' | 'running' | 'completed' | 'failed' | 'warning' | null;
  // Track task counts per crew for completion detection
  crewTaskCounts: Map<string, number>;
  crewCompletedTasks: Map<string, number>;
  crewFailed: Set<string>;

  // Actions
  setCurrentJobId: (jobId: string | null) => void;
  setIsExecuting: (isExecuting: boolean) => void;
  handleTraceUpdate: (trace: TraceData) => void;
  startTracking: (jobId: string) => void;
  stopTracking: () => void;
  getCrewNodeStatus: (crewName: string) => CrewNodeState | undefined;
  clearStates: () => void;
  seedCompletedCrews: (crewNames: string[]) => void;
  loadCrewStates: (jobId: string) => Promise<void>;
}

export const useFlowExecutionStore = create<FlowExecutionState>((set, get) => ({
  currentJobId: null,
  crewNodeStates: new Map(),
  isExecuting: false,
  flowStatus: null,
  crewTaskCounts: new Map(),
  crewCompletedTasks: new Map(),
  crewFailed: new Set(),

  setCurrentJobId: (jobId: string | null) => {
    set({ currentJobId: jobId });
  },

  setIsExecuting: (isExecuting: boolean) => {
    set({ isExecuting });
  },

  handleTraceUpdate: (trace: TraceData) => {
    const state = get();

    // Only process traces for the current job
    if (!state.currentJobId || trace.job_id !== state.currentJobId) {
      return;
    }

    const eventType = trace.event_type?.toUpperCase() || '';
    const eventContext = trace.event_context?.toLowerCase() || '';

    // Check if this is a completion event based on event_context (backend sends 'task_completion')
    const isCompletionFromContext = eventContext === 'task_completion' || eventContext === 'completing_task';
    const isStartFromContext = eventContext === 'starting_task';

    // Determine effective event type considering both event_type and event_context
    let effectiveEventType = eventType;
    if (isCompletionFromContext && eventType !== 'TASK_COMPLETED') {
      effectiveEventType = 'TASK_COMPLETED';
      console.log('[FlowExecutionStore] Detected completion from event_context:', eventContext);
    } else if (isStartFromContext && eventType !== 'TASK_STARTED') {
      effectiveEventType = 'TASK_STARTED';
    }

    // Only process task-related events plus the crew-level completion signal
    // (CREW_COMPLETED drives the crew node turning green — see the handler below).
    if (!['TASK_STARTED', 'TASK_COMPLETED', 'TASK_FAILED', 'CREW_COMPLETED'].includes(effectiveEventType)) {
      return;
    }

    // Extract crew name from metadata
    // Priority: crew_name > extra_data.crew_name > agent_role
    let crewName: string | null = null;
    if (trace.trace_metadata && typeof trace.trace_metadata === 'object') {
      crewName = trace.trace_metadata.crew_name || null;

      // Try extra_data.crew_name (legacy format)
      if (!crewName) {
        const extraData = trace.trace_metadata.extra_data as Record<string, unknown> | undefined;
        if (extraData && typeof extraData === 'object') {
          crewName = (extraData.crew_name as string) || null;
        }
      }

      // Fall back to agent role if crew name not available
      if (!crewName) {
        crewName = trace.trace_metadata.agent_role || null;
      }
    }

    if (!crewName) {
      console.log('[FlowExecutionStore] No crew_name or agent_role found in trace, skipping');
      return;
    }

    console.log('[FlowExecutionStore] Processing trace - crew:', crewName, 'event:', effectiveEventType);

    set((store) => {
      const newCrewNodeStates = new Map(store.crewNodeStates);
      const newCrewTaskCounts = new Map(store.crewTaskCounts);
      const newCrewCompletedTasks = new Map(store.crewCompletedTasks);
      const newCrewFailed = new Set(store.crewFailed);

      // Initialize crew state if not exists
      if (!newCrewNodeStates.has(crewName!)) {
        newCrewNodeStates.set(crewName!, {
          status: 'pending',
          started_at: undefined,
          completed_at: undefined,
          task_count: 0,
          completed_count: 0,
        });
        newCrewTaskCounts.set(crewName!, 0);
        newCrewCompletedTasks.set(crewName!, 0);
      }

      const currentState = newCrewNodeStates.get(crewName!)!;
      const timestamp = trace.created_at || new Date().toISOString();

      if (effectiveEventType === 'TASK_STARTED') {
        const taskCount = (newCrewTaskCounts.get(crewName!) || 0) + 1;
        newCrewTaskCounts.set(crewName!, taskCount);

        // Update to running if not already failed
        if (currentState.status === 'pending') {
          newCrewNodeStates.set(crewName!, {
            ...currentState,
            status: 'running',
            started_at: timestamp,
            task_count: taskCount,
          });
        } else {
          newCrewNodeStates.set(crewName!, {
            ...currentState,
            task_count: taskCount,
          });
        }
      } else if (effectiveEventType === 'TASK_COMPLETED') {
        const completedCount = (newCrewCompletedTasks.get(crewName!) || 0) + 1;
        newCrewCompletedTasks.set(crewName!, completedCount);

        // NOTE: do NOT mark the crew 'completed' on a task completing. Tasks run
        // sequentially, so task_count only reflects tasks STARTED so far — after
        // the first task, completedCount >= taskCount is trivially true (the next
        // task hasn't emitted TASK_STARTED yet) and the node would turn green
        // prematurely. Completion is driven by the crew-level CREW_COMPLETED event,
        // which fires only after ALL of the crew's tasks finish.
        newCrewNodeStates.set(crewName!, {
          ...currentState,
          completed_count: completedCount,
        });
      } else if (effectiveEventType === 'CREW_COMPLETED') {
        // Authoritative "this crew node finished all its tasks" signal.
        if (!newCrewFailed.has(crewName!)) {
          newCrewNodeStates.set(crewName!, {
            ...currentState,
            status: 'completed',
            completed_at: timestamp,
          });
        }
      } else if (effectiveEventType === 'TASK_FAILED') {
        newCrewFailed.add(crewName!);
        newCrewNodeStates.set(crewName!, {
          ...currentState,
          status: 'failed',
          failed_at: timestamp,
        });
      }

      return {
        crewNodeStates: newCrewNodeStates,
        crewTaskCounts: newCrewTaskCounts,
        crewCompletedTasks: newCrewCompletedTasks,
        crewFailed: newCrewFailed,
      };
    });
  },

  startTracking: (jobId: string) => {
    console.log('[FlowExecutionStore] Starting SSE-based tracking for:', jobId);
    set({
      currentJobId: jobId,
      isExecuting: true,
      flowStatus: 'running',
      crewNodeStates: new Map(),
      crewTaskCounts: new Map(),
      crewCompletedTasks: new Map(),
      crewFailed: new Set(),
    });
  },

  stopTracking: () => {
    console.log('[FlowExecutionStore] Stopping tracking');
    set({ isExecuting: false });
  },

  getCrewNodeStatus: (crewName: string) => {
    return get().crewNodeStates.get(crewName);
  },

  clearStates: () => {
    set({
      currentJobId: null,
      crewNodeStates: new Map(),
      isExecuting: false,
      flowStatus: null,
      crewTaskCounts: new Map(),
      crewCompletedTasks: new Map(),
      crewFailed: new Set(),
    });
  },

  // Pre-mark already-completed crews (from a resumed checkpoint) as green so the
  // nodes before the chosen resume point show completed immediately. Polling merges
  // (never removes) and 'completed' is terminal, so these survive subsequent updates.
  seedCompletedCrews: (crewNames: string[]) => {
    if (!crewNames || crewNames.length === 0) return;
    set((store) => {
      const crewNodeStates = new Map(store.crewNodeStates);
      const timestamp = new Date().toISOString();
      for (const crewName of crewNames) {
        const current = crewNodeStates.get(crewName);
        // Don't downgrade a crew that's already running/completed in this session
        if (current && (current.status === 'running' || current.status === 'completed')) continue;
        crewNodeStates.set(crewName, { status: 'completed', completed_at: timestamp });
      }
      return { crewNodeStates };
    });
  },

  loadCrewStates: async (jobId: string) => {
    try {
      console.log('[FlowExecutionStore] Loading crew states for job:', jobId);

      // Fetch traces for the job. Only crew/task names and states are read from
      // them (trace_metadata, which preview_chars does not trim), so the long
      // text of each row is cut server-side.
      const response = await apiClient.get(`/traces/job/${jobId}`, {
        params: { limit: 500, offset: 0, preview_chars: 2000 }
      });

      if (!response.data || !response.data.traces) {
        console.log('[FlowExecutionStore] No traces found for job:', jobId);
        return;
      }

      const traces = response.data.traces as TraceData[];

      // Process traces to compute crew states
      const crewNodeStates = new Map<string, CrewNodeState>();
      const crewTaskCounts = new Map<string, number>();
      const crewCompletedTasks = new Map<string, number>();
      const crewFailed = new Set<string>();

      for (const trace of traces) {
        const eventType = trace.event_type?.toUpperCase() || '';

        if (!['TASK_STARTED', 'TASK_COMPLETED', 'TASK_FAILED', 'CREW_COMPLETED'].includes(eventType)) {
          continue;
        }

        // Extract crew name from metadata
        let crewName: string | null = null;
        if (trace.trace_metadata && typeof trace.trace_metadata === 'object') {
          crewName = trace.trace_metadata.crew_name || null;

          if (!crewName) {
            const extraData = trace.trace_metadata.extra_data as Record<string, unknown> | undefined;
            if (extraData && typeof extraData === 'object') {
              crewName = (extraData.crew_name as string) || null;
            }
          }

          if (!crewName) {
            crewName = trace.trace_metadata.agent_role || null;
          }
        }

        if (!crewName) continue;

        // Initialize crew state if not exists
        if (!crewNodeStates.has(crewName)) {
          crewNodeStates.set(crewName, {
            status: 'pending',
            task_count: 0,
            completed_count: 0,
          });
          crewTaskCounts.set(crewName, 0);
          crewCompletedTasks.set(crewName, 0);
        }

        const currentState = crewNodeStates.get(crewName)!;
        const timestamp = trace.created_at || new Date().toISOString();

        if (eventType === 'TASK_STARTED') {
          const taskCount = (crewTaskCounts.get(crewName) || 0) + 1;
          crewTaskCounts.set(crewName, taskCount);

          if (currentState.status === 'pending') {
            crewNodeStates.set(crewName, {
              ...currentState,
              status: 'running',
              started_at: timestamp,
              task_count: taskCount,
            });
          } else {
            crewNodeStates.set(crewName, {
              ...currentState,
              task_count: taskCount,
            });
          }
        } else if (eventType === 'TASK_COMPLETED') {
          const completedCount = (crewCompletedTasks.get(crewName) || 0) + 1;
          crewCompletedTasks.set(crewName, completedCount);

          // Completion is driven by CREW_COMPLETED, not the per-task count — see
          // the equivalent note in handleTraceUpdate. Just track progress here.
          crewNodeStates.set(crewName, {
            ...currentState,
            completed_count: completedCount,
          });
        } else if (eventType === 'CREW_COMPLETED') {
          if (!crewFailed.has(crewName)) {
            crewNodeStates.set(crewName, {
              ...currentState,
              status: 'completed',
              completed_at: timestamp,
            });
          }
        } else if (eventType === 'TASK_FAILED') {
          crewFailed.add(crewName);
          crewNodeStates.set(crewName, {
            ...currentState,
            status: 'failed',
            failed_at: timestamp,
          });
        }
      }

      console.log('[FlowExecutionStore] Loaded crew states:', Array.from(crewNodeStates.entries()));

      set({
        currentJobId: jobId,
        isExecuting: true,
        crewNodeStates,
        crewTaskCounts,
        crewCompletedTasks,
        crewFailed,
      });
    } catch (error) {
      console.error('[FlowExecutionStore] Failed to load crew states:', error);
    }
  },
}));

// Listen for flow execution events and trace updates
if (typeof window !== 'undefined') {
  // Handle trace updates from SSE (via useGlobalExecutionSSE)
  window.addEventListener('traceUpdate', ((event: CustomEvent) => {
    const detail = event.detail;
    if (detail && detail.trace) {
      useFlowExecutionStore.getState().handleTraceUpdate(detail.trace);
    }
  }) as EventListener);

  window.addEventListener('jobCreated', ((event: CustomEvent) => {
    const detail = event.detail;
    if (detail && detail.jobId) {
      // ALWAYS clear previous states when any job is created
      // This ensures crew nodes reset to default state before new execution starts
      console.log('[FlowExecutionStore] Job created, clearing all previous crew node states');
      useFlowExecutionStore.getState().clearStates();

      // Check if this is a flow execution - prefer explicit isFlow flag, fallback to job name check
      const isFlowExecution = detail.isFlow === true || detail.jobName?.toLowerCase().includes('flow');
      if (isFlowExecution) {
        console.log('[FlowExecutionStore] Flow execution started, beginning SSE tracking for:', detail.jobId);
        useFlowExecutionStore.getState().startTracking(detail.jobId);
      }
    }
  }) as EventListener);

  window.addEventListener('jobCompleted', ((event: CustomEvent) => {
    const detail = event.detail;
    const store = useFlowExecutionStore.getState();
    if (detail && detail.jobId === store.currentJobId) {
      console.log('[FlowExecutionStore] Flow execution completed:', detail.jobId);

      // Set flow-level status to completed — CrewNode uses this as fallback
      // when no per-crew trace events arrived via SSE
      useFlowExecutionStore.setState({ flowStatus: 'completed' });

      // Mark all still-running crew nodes as completed.
      // Due to a race condition, the per-job SSE connection may close before the
      // TraceBroadcastService polls the final task_completed traces from the DB.
      // Since the job completed successfully, all crews must have finished.
      const { crewNodeStates } = store;
      if (crewNodeStates.size > 0) {
        const updatedStates = new Map(crewNodeStates);
        let updated = false;
        for (const [key, crewState] of updatedStates.entries()) {
          if (crewState.status === 'running' || crewState.status === 'pending') {
            updatedStates.set(key, {
              ...crewState,
              status: 'completed',
              completed_at: new Date().toISOString(),
            });
            updated = true;
            console.log('[FlowExecutionStore] Marked crew as completed on job finish:', key);
          }
        }
        if (updated) {
          useFlowExecutionStore.setState({ crewNodeStates: updatedStates });
        }
      }

      // After a short delay (so the backend can persist the final traces),
      // rebuild crew node states from the authoritative DB trace list. The per-job
      // SSE can close before the last task_completed traces are written, which
      // leaves a crew that actually ran (e.g. a router's downstream target) without
      // a 'completed' state and therefore uncolored. loadCrewStates recomputes every
      // crew that produced traces; crews that never ran (unmatched router branches)
      // have no traces and correctly stay idle.
      const completedJobId = detail.jobId;
      setTimeout(() => {
        void (async () => {
          try {
            await useFlowExecutionStore.getState().loadCrewStates(completedJobId);
          } catch (e) {
            console.warn('[FlowExecutionStore] Trace reconciliation on completion failed:', e);
          }

          // The job succeeded, so any crew still marked running/pending (e.g. a
          // crew whose final task_completed trace is not yet queryable) is complete.
          const states = useFlowExecutionStore.getState().crewNodeStates;
          const finalized = new Map(states);
          let changed = false;
          for (const [key, crewState] of finalized.entries()) {
            if (crewState.status === 'running' || crewState.status === 'pending') {
              finalized.set(key, {
                ...crewState,
                status: 'completed',
                completed_at: new Date().toISOString(),
              });
              changed = true;
            }
          }
          useFlowExecutionStore.setState({
            ...(changed ? { crewNodeStates: finalized } : {}),
            isExecuting: false,
            flowStatus: 'completed',
          });
          useFlowExecutionStore.getState().stopTracking();
        })();
      }, 1000);

      // DON'T clear crew node states on completion - keep them visible until next run starts
      // Crew node states will be cleared when a new job is created (in jobCreated event handler)
    }
  }) as EventListener);

  window.addEventListener('jobFailed', ((event: CustomEvent) => {
    const detail = event.detail;
    const store = useFlowExecutionStore.getState();
    if (detail && detail.jobId === store.currentJobId) {
      console.log('[FlowExecutionStore] Flow execution failed:', detail.jobId);

      // A run that merely TIMED OUT while finalizing produced its outputs (e.g. the
      // UC Metric Views were deployed) — present the crew nodes as an orange
      // 'warning', not the red 'failed' error. See src/utils/lateTimeout.ts.
      const lateTimeout = isLateTimeoutError(detail.error);
      const terminalStatus = lateTimeout ? 'warning' : 'failed';

      // Set flow-level status — CrewNode uses this as fallback
      useFlowExecutionStore.setState({ flowStatus: terminalStatus });

      // Mark all still-running crew nodes with the terminal status
      const { crewNodeStates } = store;
      if (crewNodeStates.size > 0) {
        const updatedStates = new Map(crewNodeStates);
        let updated = false;
        for (const [key, crewState] of updatedStates.entries()) {
          if (crewState.status === 'running' || crewState.status === 'pending') {
            updatedStates.set(key, {
              ...crewState,
              status: terminalStatus,
              ...(lateTimeout
                ? { completed_at: new Date().toISOString() }
                : { failed_at: new Date().toISOString() }),
            });
            updated = true;
            console.log(`[FlowExecutionStore] Marked crew as ${terminalStatus} on job end:`, key);
          }
        }
        if (updated) {
          useFlowExecutionStore.setState({ crewNodeStates: updatedStates });
        }
      }

      store.stopTracking();

      // DON'T clear crew node states on failure - keep them visible until next run starts
      // Crew node states will be cleared when a new job is created (in jobCreated event handler)
    }
  }) as EventListener);

  window.addEventListener('jobStopped', ((event: CustomEvent) => {
    const detail = event.detail;
    const store = useFlowExecutionStore.getState();
    // Clear states if this is the tracked flow job, OR if no specific job is tracked
    // (covers the case where the user stops from ExecutionHistory which may not match currentJobId)
    if (detail && (detail.jobId === store.currentJobId || store.isExecuting)) {
      console.log('[FlowExecutionStore] Flow execution stopped:', detail.jobId);
      store.clearStates();
    }
  }) as EventListener);

  // Expose store for debugging
  (window as unknown as { useFlowExecutionStore: typeof useFlowExecutionStore }).useFlowExecutionStore = useFlowExecutionStore;
}
