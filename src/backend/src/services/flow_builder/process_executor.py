"""Process-based flow executor for isolated AI flow execution.

This module implements process-based execution for CrewAI flows, providing
true isolation and reliable termination capabilities similar to crew execution.

Process isolation ensures that:
- Flow failures don't affect the main application
- Resources are properly cleaned up on termination
- Child processes (crews within flows) are tracked and terminated on stop requests
- Memory and CPU usage are isolated per execution

Key Features:
    - True process isolation for flow execution
    - Graceful and forceful termination support
    - Child process tracking and cleanup (including crew processes)
    - Subprocess logging configuration
    - Signal handling for clean shutdown
    - Multi-tenant support through group context

Architecture:
    The executor spawns flows in separate OS processes using multiprocessing,
    allowing complete control over the execution lifecycle including the
    ability to forcefully terminate stuck or runaway processes.

Example:
    >>> executor = ProcessFlowExecutor()
    >>> task = await executor.execute_flow_async(
    ...     execution_id="exec_123",
    ...     flow_config=config,
    ...     group_context=context
    ... )
    >>> # Later, if needed:
    >>> await executor.stop_execution("exec_123")
"""

# Global hardening: disable CrewAI cloud tracing/telemetry and suppress interactive
# prompts at module import time. Deliberately runs before the imports below, so it
# must not use the module logger (not configured yet).
import builtins as _kasal_builtins_mod
import contextlib
import os as _kasal_fe_env

with contextlib.suppress(Exception):
    _kasal_fe_env.environ["CREWAI_TRACING_ENABLED"] = "false"
    _kasal_fe_env.environ["CREWAI_TELEMETRY_OPT_OUT"] = "1"
    _kasal_fe_env.environ["CREWAI_ANALYTICS_OPT_OUT"] = "1"
    _kasal_fe_env.environ["CREWAI_CLOUD_TRACING"] = "false"
    _kasal_fe_env.environ["CREWAI_CLOUD_TRACING_ENABLED"] = "false"
    _kasal_fe_env.environ["CREWAI_VERBOSE"] = "false"
    _kasal_fe_env.environ["PYTHONUNBUFFERED"] = "0"


# Suppress interactive prompts globally
with contextlib.suppress(Exception):

    def _kasal_noinput_global(prompt: object = None) -> str:
        with contextlib.suppress(Exception):
            if prompt:
                print(
                    f"[FLOW_SUBPROCESS] Suppressed interactive prompt at import: {prompt}"
                )
        return "n"

    _kasal_builtins_mod.input = _kasal_noinput_global

# Also disable common CLI confirm/prompt mechanisms if present (click)
with contextlib.suppress(Exception):
    import click as _kasal_click

    _kasal_click.confirm = lambda *a, **k: False
    _kasal_click.prompt = lambda *a, **k: ""  # type: ignore[assignment]  # monkeypatch

import asyncio
import logging
import multiprocessing as mp
import os
import sys
from multiprocessing.process import BaseProcess
from typing import Any, Dict, Optional

from src.core.logger import LoggerManager
from src.services.execution.child_run import (
    InvalidRunPayload,
    close_child_process,
    configure_engine_environment,
    failed_run,
    install_stop_signal_handlers,
    read_run_payload,
)
from src.services.execution.process_tree import (
    terminate_owned_processes,
    terminate_process_tree,
)
from src.services.execution.run_admission import (
    RunCancelledWhileQueued,
    queue_status_callbacks,
    relaunches_same_execution,
    run_admission,
    stopped_while_queued,
)
from src.services.execution.run_shutdown import track_current_task
from src.services.execution.run_tenant import (
    refuse_tenantless_run,
    require_run_group_id,
)
from src.services.execution.run_wait import (
    collect_result,
    flush_queues_before_exit,
    run_deadline,
)
from src.services.flow_builder.completion_payload import settle_outcome
from src.services.flow_builder.flow_child_result import child_result
from src.services.flow_builder.flow_child_run import (
    FlowChildRun,
    adopt_group_context,
    close_run_loop,
    run_flow_body,
)

# Use the flow logger for all flow-related operations
logger = LoggerManager.get_instance().flow


def run_flow_in_process(
    execution_id: str,
    flow_config: Dict[str, Any],
    inputs: Optional[Dict[str, Any]] = None,
    group_context: Any = None,  # Group context for tenant isolation
    log_queue: Optional[Any] = None,  # Queue for sending logs to main process
) -> Dict[str, Any]:
    """Execute a flow in this spawned interpreter and return its result dict.

    The parent spawns this through multiprocessing, one interpreter per run.
    It prepares the environment, reads the payload, owns the process (stop
    signals, the captured stdout, the processes the run leaves behind) and
    turns any failure into a FAILED result. The run itself, on its own event
    loop, is ``flow_child_run``; what it returns is ``flow_child_result``.

    Args:
        execution_id: The execution this process runs, for logs and traces.
        flow_config: The configuration to rebuild the flow from (nodes, edges,
            flow_config, settings); a JSON string is accepted.
        inputs: Not read: a flow's inputs travel inside ``flow_config``.
        group_context: The run's tenant (group ids, access token).
        log_queue: Queue the run's logs stream to the parent on.

    Returns:
        ``status`` (COMPLETED, FAILED or WAITING_FOR_APPROVAL), ``execution_id``,
        ``process_id``, and ``result`` or ``error`` (plus ``traceback`` when
        the run raised).
    """
    # FIRST: allow-listed environment, subprocess mode (flow AND crew, so the
    # OTel exporter writes directly to the DB), debug tracing, execution id and
    # the base DATABASE_TYPE (subprocess_bootstrap.prepare_child_environment).
    from src.services.execution.subprocess_bootstrap import (
        adopt_payload,
        configure_subprocess_logging,
        prepare_child_environment,
        suppress_stdout_stderr,
    )

    prepare_child_environment(execution_id, "flow")
    # Pin this interpreter's engine from the payload — same contract as the crew
    # subprocess; see services/execution/harness_choice.py.
    adopt_payload(flow_config if isinstance(flow_config, dict) else None)
    try:
        flow_config = read_run_payload(flow_config, name="flow_config")
    except InvalidRunPayload as invalid:
        print(f"[FLOW_SUBPROCESS ERROR] {invalid}", file=sys.stderr)
        return failed_run(execution_id, str(invalid))

    original_stdout, original_stderr, captured_output = suppress_stdout_stderr()
    install_stop_signal_handlers()
    run_logger = logger
    try:
        configure_engine_environment()
        run_logger = configure_subprocess_logging(execution_id, process_type="flow")
        run_logger.info(
            "[FLOW_SUBPROCESS] Starting flow execution in subprocess (PID: %s)",
            os.getpid(),
        )
        run = FlowChildRun(
            execution_id=execution_id,
            flow_config=flow_config,
            group_context=group_context,
            group_id=adopt_group_context(group_context, flow_config, run_logger),
            log_queue=log_queue,
            log=run_logger,
        )
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            result = loop.run_until_complete(run_flow_body(run))
            return child_result(execution_id, result, run_logger)
        finally:
            close_run_loop(loop, run_logger)
    except Exception as e:
        # The process boundary: whatever the run raised becomes its FAILED
        # result, which the parent stores and shows.
        error_logger = logging.getLogger("flow")
        error_logger.error(
            "Process %s error in flow execution for %s: %s",
            os.getpid(),
            execution_id,
            e,
            exc_info=True,
        )
        return failed_run(execution_id, str(e), with_traceback=True)
    finally:
        close_child_process(
            captured_output, original_stdout, original_stderr, run_logger
        )


def _stamp_flow_identity(
    flow_config: dict[str, object], group_context: object, execution_id: str
) -> None:
    """Write the run's tenant, user token and execution id into its payload.

    SECURITY: ``group_id`` is REQUIRED for multi-tenant isolation in the
    subprocess; ``user_token`` is the OBO credential ``databricks_auth.py``
    prefers; ``execution_id`` scopes short-term memory to this run.

    Raises:
        RunTenantError: the context names no teamspace. ``run_flow_isolated``
            refuses such a run before admission, so this only fires if a
            caller skipped that check.
    """
    group_id = require_run_group_id(group_context)
    flow_config["group_id"] = group_id
    logger.info("[ProcessFlowExecutor] Added group_id to flow_config: %s", group_id)
    user_token = getattr(group_context, "access_token", None)
    if user_token:
        flow_config["user_token"] = user_token
        logger.info(
            "[ProcessFlowExecutor] Added user_token to flow_config for OBO authentication"
        )
    flow_config["execution_id"] = execution_id


class ProcessFlowExecutor:
    """High-performance process-based executor for isolated CrewAI flow execution.

    This executor manages CrewAI flow executions in separate OS processes,
    providing complete isolation, resource management, and the ability to
    forcefully terminate stuck or runaway executions.

    Unlike thread-based execution, process isolation guarantees:
    - Complete memory separation between executions
    - Ability to forcefully terminate without affecting other executions
    - No resource leaks or zombie processes
    - Protection of the main application from flow failures
    - Proper cleanup of all child processes (including crew processes)

    Features:
        - One process per execution (no shared pool)
        - One concurrent-run limit shared with Agent Builder (run_admission)
        - Graceful and forceful termination support
        - Child process tracking and cleanup (including crew subprocesses)
        - Async/await interface for non-blocking operations
        - Comprehensive error handling and recovery

    Attributes:
        _ctx: Multiprocessing context using 'spawn' for better isolation
        _running_processes: Dictionary tracking active processes by execution ID
        _metrics: Dictionary tracking execution statistics

    Example:
        >>> executor = ProcessFlowExecutor()
        >>> result = await executor.run_flow_isolated(
        ...     execution_id="exec_123",
        ...     flow_config=config
        ... )
        >>> # To stop an execution:
        >>> stopped = await executor.terminate_execution("exec_123")
    """

    def __init__(self) -> None:
        """Initialize the process executor.

        How many runs may go at once is not decided here: flow and crew runs
        share one limit, ``run_admission`` in ``services/execution``.

        Note:
            Uses 'spawn' context instead of 'fork' for better isolation
            and to avoid shared memory issues between processes.
        """
        # Use spawn method for better isolation
        self._ctx = mp.get_context("spawn")

        # Configure subprocess to suppress output
        os.environ["PYTHONUNBUFFERED"] = "0"
        os.environ["CREWAI_VERBOSE"] = "false"

        # NO POOL - we create individual processes per execution
        self._running_processes: Dict[str, BaseProcess] = {}

        # Metrics
        self._metrics: Dict[str, int] = {
            "total_executions": 0,
            "active_executions": 0,
            "completed_executions": 0,
            "failed_executions": 0,
            "paused_executions": 0,
            "terminated_executions": 0,
        }

        logger.info("ProcessFlowExecutor initialized for per-execution processes")

    @staticmethod
    def _run_flow_wrapper(
        execution_id: str,
        flow_config: Dict[str, Any],
        inputs: Optional[Dict[str, Any]],
        group_context: Any,
        result_queue: mp.Queue,
        log_queue: mp.Queue,
    ) -> None:
        """
        Wrapper to run flow in subprocess and put result in queue.

        This method runs in the subprocess and handles the flow execution.
        """
        try:
            # Run the flow execution
            result = run_flow_in_process(
                execution_id, flow_config, inputs, group_context, log_queue
            )
            # Put result in the queue
            result_queue.put(result)
        except Exception as e:
            # Put error result in the queue
            result_queue.put(
                {"status": "FAILED", "execution_id": execution_id, "error": str(e)}
            )
        finally:
            # CRITICAL: Explicitly exit the subprocess after putting result in queue
            # Without this, the process stays alive waiting for background threads/tasks
            # This prevents zombie subprocess accumulation

            # Flush and close all logging handlers to prevent blocking on I/O
            import logging

            logging.shutdown()

            # Force exit the subprocess
            import os

            # Log that we're exiting (might not be written if handlers already closed)
            with contextlib.suppress(Exception):
                logger = logging.getLogger("flow")
                logger.info(
                    f"[SUBPROCESS EXIT] Process {os.getpid()} exiting for execution {execution_id}"
                )

            # put() only hands the result to a feeder thread; os._exit kills
            # that thread wherever it is. Flush both queues first (the parent
            # is reading them) or the result can be lost or cut short.
            flush_queues_before_exit(result_queue, log_queue)

            # CRITICAL: Use os._exit(0) instead of sys.exit(0)
            # os._exit(0) forcefully terminates without waiting for non-daemon threads
            # This is necessary because HITL flows leave background tasks running
            # (LogWriterTask writers, event listeners) that prevent sys.exit(0) from completing
            # Normal sys.exit(0) waits for all threads → process hangs as zombie
            # os._exit(0) terminates immediately → process exits cleanly
            os._exit(0)

    async def run_flow_isolated(
        self,
        execution_id: str,
        flow_config: Dict[str, Any],
        group_context: Any,  # MANDATORY - for tenant isolation
        inputs: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Run a flow in an isolated process using direct Process control.

        Waits for a run slot first (``run_admission``). While queued the run
        is PENDING and holds no thread; a stop request removes it from the
        queue. ``timeout`` counts from when the subprocess starts. A HITL
        relaunch of this id takes over the slot its paused run still releases.

        Args:
            execution_id: Unique identifier for the execution
            flow_config: Configuration to build the flow
            group_context: Group context for tenant isolation (MANDATORY)
            inputs: Optional inputs for the flow
            timeout: Optional timeout in seconds of run time

        Returns:
            Dictionary with execution results
        """
        logger.info(f"[ProcessFlowExecutor] run_flow_isolated for {execution_id}")
        # The teardown waits for this run's own log write before the database closes.
        track_current_task()
        # No teamspace: FAILED before it takes a slot, and nothing is spawned.
        refusal = refuse_tenantless_run(
            execution_id, group_context, "[ProcessFlowExecutor]"
        )
        if refusal is not None:
            return refusal
        takes_over = relaunches_same_execution(flow_config, execution_id)
        try:
            async with run_admission.slot(
                execution_id,
                "flow",
                takes_over=takes_over,
                **queue_status_callbacks(execution_id),
            ):
                return await self._run_admitted(
                    execution_id, flow_config, group_context, inputs, timeout
                )
        except RunCancelledWhileQueued:
            self._metrics["terminated_executions"] += 1
            return stopped_while_queued(execution_id)

    async def _run_admitted(
        self,
        execution_id: str,
        flow_config: Dict[str, Any],
        group_context: Any,
        inputs: Optional[Dict[str, Any]],
        timeout: Optional[float],
    ) -> Dict[str, Any]:
        """Spawn and supervise one flow run that holds a run slot."""
        # The payload carries the run's tenant, user token and execution id.
        # Stamped before any queue exists, so a refusal here leaks nothing.
        if isinstance(flow_config, dict):
            _stamp_flow_identity(flow_config, group_context, execution_id)

        self._metrics["total_executions"] += 1
        self._metrics["active_executions"] += 1

        # Use multiprocessing.Queue to get results from the subprocess
        result_queue = self._ctx.Queue()
        log_queue = self._ctx.Queue()

        # CRITICAL: Set KASAL_EXECUTION_ID in parent BEFORE spawning
        # This ensures the child process inherits it and psutil can see it
        # Store the old value to restore after spawning (to avoid polluting parent env)
        old_kasal_exec_id = os.environ.get("KASAL_EXECUTION_ID")
        os.environ["KASAL_EXECUTION_ID"] = execution_id
        logger.info(
            f"[ProcessFlowExecutor] Set KASAL_EXECUTION_ID={execution_id} for subprocess inheritance"
        )

        # Lakebase is NOT propagated through the environment: the child reads
        # the same configuration and re-activates it itself
        # (activate_lakebase_in_subprocess). Mutating os.environ here raced
        # every other concurrent spawn.

        try:
            # Create and start the subprocess
            process = self._ctx.Process(
                target=self._run_flow_wrapper,
                args=(
                    execution_id,
                    flow_config,
                    inputs,
                    group_context,
                    result_queue,
                    log_queue,
                ),
                daemon=False,  # Don't make daemon so it can spawn its own child processes (crews)
            )

            run_admission.claim_start(execution_id)  # a stop since admission wins
            self._running_processes[execution_id] = process

            # Start the process. The run clock starts here, not before the
            # run was admitted: time spent queued is not run time.
            process.start()
            deadline = run_deadline(timeout)
            logger.info(
                f"[ProcessFlowExecutor] Started flow process {process.pid} for execution {execution_id}"
            )
        except Exception:
            # Spawning failed before the main try/finally below could run; close
            # the queues here so their semaphores are not leaked, and roll back
            # the metric we incremented above.
            self._metrics["active_executions"] -= 1
            self._close_queue(result_queue)
            self._close_queue(log_queue)
            raise
        finally:
            # Restore parent's environment
            if old_kasal_exec_id is not None:
                os.environ["KASAL_EXECUTION_ID"] = old_kasal_exec_id
            else:
                os.environ.pop("KASAL_EXECUTION_ID", None)

        # Live event relay (LLM token chunks + lifecycle trace frames → SSE).
        # The flow path never had a child→parent reader; the crew path's
        # relay is reused here.
        from src.services.execution.event_pipe import relay_execution_events

        relay_task = asyncio.create_task(
            relay_execution_events(log_queue, execution_id, group_context)
        )

        settled = False  # counted once the result is read, before the log write
        try:
            # Read the result while the child runs, then wait for its exit;
            # never join first (see services/execution/run_wait.py).
            drained = await collect_result(process, result_queue, deadline)
            result = drained[0] if drained else self._no_result(execution_id, process)
            settled = settle_outcome(self._metrics, result)  # a gate pause: paused

            # The child has exited; append a parent-side EOF so the relay
            # drains the final frames and stops deterministically.
            from src.services.execution.event_pipe import put_parent_eof

            put_parent_eof(log_queue)
            try:
                await asyncio.wait_for(relay_task, timeout=5.0)
            except asyncio.TimeoutError:
                relay_task.cancel()
                try:
                    await relay_task
                except asyncio.CancelledError:
                    pass

            # Reads the run's lines from flow.log and writes them to the database.
            await self._process_log_queue(log_queue, execution_id, group_context)
            return result

        except asyncio.TimeoutError:
            logger.error(f"Flow execution {execution_id} timed out after {timeout}s")
            await self.terminate_execution(execution_id)
            self._metrics["failed_executions"] += 1
            return {
                "status": "FAILED",
                "execution_id": execution_id,
                "error": f"Execution timed out after {timeout} seconds",
            }
        except Exception as e:
            logger.error(f"Error waiting for flow execution {execution_id}: {e}")
            self._metrics["failed_executions"] += 0 if settled else 1
            return {"status": "FAILED", "execution_id": execution_id, "error": str(e)}
        finally:
            # The relay must finish before log_queue closes (error paths skip the drain).
            if not relay_task.done():
                relay_task.cancel()
                try:
                    await relay_task
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    logger.debug("Log relay ended with an error: %s", exc)

            if not settled:
                self._metrics["active_executions"] -= 1
            # Clean up tracking; a timed-out or failed run may still be alive.
            tracked = self._running_processes.pop(execution_id, None)
            if tracked is not None and tracked.is_alive():
                try:
                    await asyncio.to_thread(terminate_process_tree, tracked)
                except Exception as e:
                    logger.error(f"Error terminating flow process {execution_id}: {e}")

            # CRITICAL: Close the per-execution multiprocessing queues so their
            # internal semaphores (rlock/wlock/sem -> 3 named POSIX semaphores
            # each) are released. Without this they leak and the resource_tracker
            # reports "leaked semaphore objects to clean up at shutdown".
            self._close_queue(result_queue)
            self._close_queue(log_queue)

    @staticmethod
    def _close_queue(queue: Any) -> None:
        """Safely close a multiprocessing.Queue and release its semaphores.

        A spawn-context ``mp.Queue`` is backed by three SemLock primitives
        (``_rlock``, ``_wlock``, ``_sem``) that the OS tracks as named
        semaphores. They are only released when the queue's feeder thread is
        joined via ``close()`` + ``join_thread()``; relying on garbage
        collection at interpreter shutdown produces the resource_tracker
        leak warning. This is safe to call multiple times.
        """
        if queue is None:
            return
        try:
            queue.cancel_join_thread()
            queue.close()
            queue.join_thread()
        except Exception as e:
            logger.debug(f"[ProcessFlowExecutor] Error closing queue: {e}")

    @staticmethod
    def _no_result(execution_id: str, process: Any) -> Dict[str, Any]:
        """The result for a child that exited without writing one."""
        exit_code = process.exitcode
        logger.info(
            f"Flow process {process.pid} ended without a result (exit code "
            f"{exit_code}). This is normal if the flow was stopped."
        )
        return {
            "status": "FAILED",
            "execution_id": execution_id,
            "error": "Process ended without producing result (may have been stopped)",
            "exit_code": exit_code,
        }

    async def terminate_execution(
        self, execution_id: str, graceful: bool = False
    ) -> bool:
        """
        Terminate a running flow execution.

        This method handles termination in multiple ways:
        1. The tracked process and its own descendants (the flow's crews)
        2. When untracked, this server's own subprocesses whose
           KASAL_EXECUTION_ID equals execution_id exactly. A process left
           behind by a previous server (e.g. after a reload) is not ours to
           find, and is not touched.

        Args:
            execution_id: ID of the execution to terminate
            graceful: If True, send SIGTERM first; if False, send SIGKILL directly

        Returns:
            True if termination successful, False otherwise
        """
        if run_admission.cancel_waiting(execution_id):
            logger.info(f"[FLOW_STOP] {execution_id} was queued; removed it")
            return True
        logger.info("[FLOW_STOP] ========== FLOW STOP REQUESTED ==========")
        logger.info(f"[FLOW_STOP] execution_id: {execution_id}")
        logger.info(f"[FLOW_STOP] graceful: {graceful}")
        logger.info(
            f"[FLOW_STOP] Tracked processes: {list(self._running_processes.keys())}"
        )
        terminated = False

        # First, the tracked process and its own descendants (the flow's crews)
        process = self._running_processes.pop(execution_id, None)
        if process is not None:
            logger.info(
                f"[FLOW_STOP] Found process in tracking: PID={process.pid}, alive={process.is_alive()}"
            )
            try:
                terminated = await asyncio.to_thread(
                    terminate_process_tree,
                    process,
                    graceful=graceful,
                    grace_timeout=5,
                )
                logger.info(f"[FLOW_STOP] Process {process.pid} stopped: {terminated}")
            except Exception as e:
                logger.error(f"[FLOW_STOP] Error terminating tracked process: {e}")
        else:
            logger.info(
                "[FLOW_STOP] Process NOT found in tracking (server may have reloaded)"
            )

        # Untracked: only this server's own subprocesses whose
        # KASAL_EXECUTION_ID equals execution_id exactly. Never a host-wide scan.
        if not terminated:
            try:
                terminated = (
                    await asyncio.to_thread(
                        terminate_owned_processes, execution_id, graceful=graceful
                    )
                    > 0
                )
            except Exception as e:
                logger.error(f"[FLOW_STOP] Error terminating owned processes: {e}")

        if terminated:
            self._metrics["terminated_executions"] += 1
            logger.info("[FLOW_STOP] ========== FLOW STOP SUCCESSFUL ==========")
        else:
            logger.warning(
                "[FLOW_STOP] ========== FLOW STOP FAILED - NO PROCESS FOUND =========="
            )

        return terminated

    async def _process_log_queue(
        self, log_queue: Any, execution_id: str, group_context: Any = None
    ) -> None:
        """
        Process logs from flow.log file and write them to the execution_logs table.

        This method reads the flow.log file, extracts logs for the specific execution,
        and writes them to the database for persistent storage and later retrieval.

        NOTE: This is a non-critical operation. If it fails, the flow execution is still
        considered successful. Traces are captured separately by LogWriterTask.

        Args:
            log_queue: Not used anymore, kept for compatibility
            execution_id: The execution ID for logging
            group_context: Optional group context for multi-tenant isolation
        """
        logger.info(
            f"[ProcessFlowExecutor] Processing logs from flow.log for {execution_id}"
        )

        from pathlib import Path

        from src.services.execution.run_shutdown import ingest_run_logs

        await ingest_run_logs(
            execution_id,
            filename="flow.log",
            default_log_dir=Path(__file__).parent.parent.parent / "logs",
            group_context=group_context,
            logger_for_run=logger,
            executor_name="ProcessFlowExecutor",
            failure_level=logging.WARNING,
        )

    def get_metrics(self) -> Dict[str, int]:
        """Get executor metrics."""
        return self._metrics.copy()

    def shutdown(self, wait: bool = True) -> None:
        """Terminate any running flow processes at application shutdown.

        Per-execution queues are normally closed in run_flow_isolated's finally
        block; this is a best-effort safety net for processes still in flight
        when the app is shutting down, so we don't leave orphaned subprocesses
        or leaked semaphores behind.
        """
        logger.info("Shutting down ProcessFlowExecutor")
        for execution_id, process in list(self._running_processes.items()):
            try:
                logger.info(
                    f"Terminating flow process {process.pid} for execution {execution_id}"
                )
                terminate_process_tree(process, wait=wait)
            except Exception as e:
                logger.error(f"Error terminating flow process for {execution_id}: {e}")

        self._running_processes.clear()
        logger.info(
            f"ProcessFlowExecutor shutdown complete. Final metrics: {self.get_metrics()}"
        )


# Global executor instance
process_flow_executor = ProcessFlowExecutor()
