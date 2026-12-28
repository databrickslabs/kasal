"""Process-based crew executor for isolated AI agent execution.

This module implements process-based execution for CrewAI crews, providing
true isolation and reliable termination capabilities that thread-based
execution cannot offer.

Process isolation ensures that:
- Crew failures don't affect the main application
- Resources are properly cleaned up on termination
- Child processes are tracked and terminated on stop requests
- Memory and CPU usage are isolated per execution

Key Features:
    - True process isolation for crew execution
    - Graceful and forceful termination support
    - Child process tracking and cleanup
    - Subprocess logging configuration
    - Signal handling for clean shutdown
    - Multi-tenant support through group context

Architecture:
    The executor spawns crews in separate OS processes using multiprocessing,
    allowing complete control over the execution lifecycle including the
    ability to forcefully terminate stuck or runaway processes.

Example:
    >>> executor = ProcessCrewExecutor()
    >>> task = await executor.execute_crew_async(
    ...     execution_id="exec_123",
    ...     crew_config=config,
    ...     group_context=context
    ... )
    >>> # Later, if needed:
    >>> await executor.stop_execution("exec_123")
"""

# Global hardening: disable CrewAI cloud tracing/telemetry and suppress interactive prompts at module import time
import contextlib

with contextlib.suppress(Exception):
    import os as _kasal_ce_env

    _kasal_ce_env.environ["CREWAI_TRACING_ENABLED"] = "false"
    _kasal_ce_env.environ["CREWAI_TELEMETRY_OPT_OUT"] = "1"
    _kasal_ce_env.environ["CREWAI_ANALYTICS_OPT_OUT"] = "1"
    _kasal_ce_env.environ["CREWAI_CLOUD_TRACING"] = "false"
    _kasal_ce_env.environ["CREWAI_CLOUD_TRACING_ENABLED"] = "false"
    _kasal_ce_env.environ["CREWAI_VERBOSE"] = "false"
    _kasal_ce_env.environ["PYTHONUNBUFFERED"] = "0"

# Suppress interactive prompts globally
with contextlib.suppress(Exception):
    import builtins as _kasal_builtins_mod

    def _kasal_noinput_global(prompt: object = None) -> str:
        with contextlib.suppress(Exception):
            if prompt:
                print(f"[SUBPROCESS] Suppressed interactive prompt at import: {prompt}")
        return "n"

    _kasal_builtins_mod.input = _kasal_noinput_global

# Also disable common CLI confirm/prompt mechanisms if present (click)
with contextlib.suppress(ImportError):
    import click as _kasal_click

    _kasal_click.confirm = lambda *a, **k: False
    _kasal_click.prompt = lambda *a, **k: ""  # type: ignore[assignment]  # monkeypatch

import asyncio
import logging
import multiprocessing as mp
import os
import sys
from datetime import datetime
from multiprocessing.process import BaseProcess
from typing import Any, Dict, Literal, Optional

from src.services.agent_builder.crew_child_run import (
    CrewChildRun,
    adopt_crew_group_context,
    close_run_loop,
    crew_output,
    prepare_and_run,
    register_databricks_context_windows,
)
from src.services.execution.child_run import (
    InvalidRunPayload,
    close_child_process,
    collect_mcp_warnings,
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
    run_admission,
    stopped_while_queued,
)
from src.services.execution.run_shutdown import track_current_task
from src.services.execution.run_wait import collect_result, run_deadline

logger = logging.getLogger(__name__)


def run_crew_in_process(
    execution_id: str,
    crew_config: Dict[str, Any],
    inputs: Optional[Dict[str, Any]] = None,
    group_context: Any = None,  # Group context for tenant isolation
    log_queue: Optional[Any] = None,  # Queue for sending logs to main process
) -> Dict[str, Any]:
    """Execute a crew in this spawned interpreter and return its result dict.

    The parent spawns this through multiprocessing, one interpreter per run.
    It prepares the environment, reads the payload, owns the process (stop
    signals, the captured stdout, the processes the run leaves behind) and
    turns any failure into a FAILED result. The crew itself, on its own event
    loop, is ``crew_child_run``.

    Args:
        execution_id: The execution this process runs, for logs and traces.
        crew_config: The configuration to rebuild the crew from (agents,
            tasks, tools, settings); a JSON string is accepted.
        inputs: The run's inputs, handed to the crew's kickoff.
        group_context: The run's tenant (group ids, access token).
        log_queue: Queue the run's logs stream to the parent on.

    Returns:
        ``status`` (COMPLETED or FAILED), ``execution_id``, ``process_id``, and
        ``result`` with ``warnings``, or ``error`` with ``traceback``.
    """
    # FIRST: allow-listed environment, subprocess mode, execution id and the
    # base DATABASE_TYPE (see subprocess_bootstrap.prepare_child_environment).
    from src.services.execution.subprocess_bootstrap import (
        configure_subprocess_logging,
        prepare_child_environment,
        suppress_stdout_stderr,
    )

    prepare_child_environment(execution_id, "crew")

    # Pin the engine for this whole interpreter, from the payload the parent
    # decided it with. Process-wide rather than a ContextVar because a crew
    # runs its tasks on a thread pool, which copies neither ContextVars nor
    # anything else — and this process serves exactly one execution.
    from src.services.execution.harness_choice import adopt_in_subprocess

    adopt_in_subprocess(crew_config if isinstance(crew_config, dict) else None)
    try:
        crew_config = read_run_payload(crew_config, name="crew_config")
    except InvalidRunPayload as invalid:
        print(f"[SUBPROCESS ERROR] {invalid}", file=sys.stderr)
        return failed_run(execution_id, str(invalid))

    from src.services.agent_builder.run_config_log import log_run_received

    original_stdout, original_stderr, captured_output = suppress_stdout_stderr()
    install_stop_signal_handlers()
    run_logger = logger
    try:
        configure_engine_environment()
        run_logger = configure_subprocess_logging(execution_id)
        register_databricks_context_windows(run_logger)
        run_logger.info(
            "Process %s preparing crew for execution %s", os.getpid(), execution_id
        )
        run_logger.info(
            "[EXECUTION_START] ========== Execution %s Started ==========",
            execution_id,
        )
        log_run_received(run_logger, execution_id, crew_config, inputs, group_context)
        # SECURITY: the subprocess has no request context; without this the
        # run's tenant isolation fails.
        adopt_crew_group_context(crew_config, group_context, run_logger)
        run = CrewChildRun(
            execution_id=execution_id,
            crew_config=crew_config,
            inputs=inputs,
            group_context=group_context,
            log_queue=log_queue,
            log=run_logger,
        )
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            result = loop.run_until_complete(prepare_and_run(run))
        finally:
            close_run_loop(loop)
        run_logger.info(
            "Process %s completed crew execution for %s", os.getpid(), execution_id
        )
        return {
            "status": "COMPLETED",
            "execution_id": execution_id,
            "result": crew_output(result),
            "process_id": os.getpid(),
            "warnings": collect_mcp_warnings(run_logger, "[SUBPROCESS]"),
        }
    except Exception as e:
        # The process boundary: whatever the run raised becomes its FAILED
        # result, which the parent stores and shows.
        error_logger = logging.getLogger("crew")
        error_logger.error(
            "Process %s error in crew execution for %s: %s",
            os.getpid(),
            execution_id,
            e,
            exc_info=True,
        )
        # The OTel provider flushes on the error path too, so the trace of
        # the work done before the failure lands.
        from src.services.otel_tracing import shutdown_provider

        shutdown_provider()
        return failed_run(execution_id, str(e), with_traceback=True)
    finally:
        close_child_process(
            captured_output, original_stdout, original_stderr, run_logger
        )


class ProcessCrewExecutor:
    """High-performance process-based executor for isolated CrewAI execution.

    This executor manages CrewAI crew executions in separate OS processes,
    providing complete isolation, resource management, and the ability to
    forcefully terminate stuck or runaway executions.

    Unlike thread-based execution, process isolation guarantees:
    - Complete memory separation between executions
    - Ability to forcefully terminate without affecting other executions
    - No resource leaks or zombie processes
    - Protection of the main application from crew failures

    Features:
        - One process per execution (no shared pool)
        - One concurrent-run limit shared with Flow Builder (run_admission)
        - Graceful and forceful termination support
        - Child process tracking and cleanup
        - Async/await interface for non-blocking operations
        - Comprehensive error handling and recovery

    Attributes:
        _ctx: Multiprocessing context using 'spawn' for better isolation
        _running_processes: Dictionary tracking active processes by execution ID

    Example:
        >>> executor = ProcessCrewExecutor()
        >>> result = await executor.execute_crew_async(
        ...     execution_id="exec_123",
        ...     crew_config=config
        ... )
        >>> # To stop an execution:
        >>> stopped = await executor.stop_execution("exec_123")
    """

    def __init__(self) -> None:
        """Initialize the process executor.

        How many runs may go at once is not decided here: crew and flow runs
        share one limit, ``run_admission`` in ``services/execution``.

        Note:
            Uses 'spawn' context instead of 'fork' for better isolation
            and to avoid shared memory issues between processes.
        """
        # Use spawn method for better isolation (fork can share memory)
        self._ctx = mp.get_context("spawn")

        # Configure subprocess to suppress output
        # Set environment variable before creating the executor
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
            "terminated_executions": 0,
        }

        logger.info("ProcessCrewExecutor initialized for per-execution processes")

    @staticmethod
    def _run_crew_wrapper(
        execution_id: str,
        crew_config: Dict[str, Any],
        inputs: Optional[Dict[str, Any]],
        group_context: Any,
        result_queue: mp.Queue,
        log_queue: mp.Queue,
    ) -> None:
        """
        Wrapper to run crew in subprocess and put result in queue.

        This method runs in the subprocess and handles the crew execution.
        """
        try:
            # Run the crew execution
            result = run_crew_in_process(
                execution_id, crew_config, inputs, group_context, log_queue
            )
            # Put result in the queue
            result_queue.put(result)
        except Exception as e:
            # Put error result in the queue
            result_queue.put(
                {"status": "FAILED", "execution_id": execution_id, "error": str(e)}
            )

    async def run_crew_isolated(
        self,
        execution_id: str,
        crew_config: Dict[str, Any],
        group_context: Any,  # MANDATORY - for tenant isolation
        inputs: Optional[Dict[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> Dict[str, Any]:
        """
        Run a crew in an isolated process using direct Process control.

        Waits for a run slot first (``run_admission``). While queued the run
        is PENDING and holds no thread; a stop request removes it from the
        queue. ``timeout`` counts from when the subprocess starts.

        Args:
            execution_id: Unique identifier for the execution
            crew_config: Configuration to build the crew
            inputs: Optional inputs for the crew
            timeout: Optional timeout in seconds of run time

        Returns:
            Dictionary with execution results
        """
        # The teardown waits for this run's own log write before the database closes.
        track_current_task()
        try:
            async with run_admission.slot(
                execution_id, "crew", **queue_status_callbacks(execution_id)
            ):
                return await self._run_admitted(
                    execution_id, crew_config, group_context, inputs, timeout
                )
        except RunCancelledWhileQueued:
            self._metrics["terminated_executions"] += 1
            return stopped_while_queued(execution_id)

    async def _run_admitted(
        self,
        execution_id: str,
        crew_config: Dict[str, Any],
        group_context: Any,
        inputs: Optional[Dict[str, Any]],
        timeout: Optional[float],
    ) -> Dict[str, Any]:
        """Spawn and supervise one crew run that holds a run slot."""
        logger.info(
            f"[ProcessCrewExecutor] run_crew_isolated called for {execution_id}"
        )
        logger.info(
            f"[DEBUG_MLFLOW] crew_config keys: {list(crew_config.keys()) if isinstance(crew_config, dict) else 'not-dict'}"
        )

        self._metrics["total_executions"] += 1
        self._metrics["active_executions"] += 1

        start_time = datetime.now()

        # Use multiprocessing.Queue to get results from the subprocess
        result_queue = self._ctx.Queue()

        # Create a separate queue for logs from subprocess to main process
        # This follows the same pattern as execution_trace - collect in subprocess, write in main
        log_queue = self._ctx.Queue()

        # ⚠️ CRITICAL WARNING: DO NOT MODIFY GROUP_CONTEXT HANDLING ⚠️
        # The group_context MUST be passed as-is to the subprocess, even though it contains
        # an access_token that cannot be pickled. This is because:
        # 1. execution_trace relies on the original GroupContext object being available
        # 2. The subprocess execution works around the pickling issue internally
        # 3. Any attempt to convert GroupContext to a dict or minimal representation will
        #    BREAK execution_trace functionality
        #
        # Previous failed attempts that broke execution_trace:
        # - Creating a minimal dict with only essential fields
        # - Using to_dict() method on GroupContext
        # - Converting to serializable format
        #
        # execution_trace and execution_logs are DIFFERENT systems:
        # - execution_trace: Taps into CrewAI event bus for structured events
        # - execution_logs: Captures raw subprocess logs (crew.log, stdout)
        # DO NOT mix their implementations!

        # Pass group_context data to crew_config for subprocess execution
        # SECURITY: group_id is REQUIRED for multi-tenant isolation in subprocess
        # The authentication priority chain (OBO → SPN → PAT) is handled by databricks_auth.py
        if group_context:
            if isinstance(crew_config, dict):
                # Add group_id for multi-tenant isolation (REQUIRED)
                if (
                    hasattr(group_context, "primary_group_id")
                    and group_context.primary_group_id
                ):
                    crew_config["group_id"] = group_context.primary_group_id
                    logger.info(
                        f"[ProcessCrewExecutor] Added group_id to crew_config: {group_context.primary_group_id}"
                    )
                else:
                    logger.error(
                        "[ProcessCrewExecutor] SECURITY: No group_id in group_context - multi-tenant isolation may fail"
                    )

                # Add user_token for OBO authentication (optional, used by databricks_auth.py)
                if (
                    hasattr(group_context, "access_token")
                    and group_context.access_token
                ):
                    crew_config["user_token"] = group_context.access_token
                    logger.info(
                        "[ProcessCrewExecutor] Added user_token to crew_config for OBO authentication"
                    )
                else:
                    logger.info(
                        "[ProcessCrewExecutor] No user_token - databricks_auth.py will use the SPN, or a PAT when no SPN is configured"
                    )

                # Add execution_id for memory session scoping
                # This is CRITICAL for short-term memory to only return results from the current run
                crew_config["execution_id"] = execution_id
                logger.info(
                    f"[ProcessCrewExecutor] Added execution_id to crew_config: {execution_id}"
                )
            else:
                logger.warning(
                    "[ProcessCrewExecutor] Cannot add user_token/group_id to crew_config - not a dict"
                )
        else:
            logger.error(
                "[ProcessCrewExecutor] SECURITY: No group_context provided - multi-tenant isolation will fail"
            )

        # Also add execution_id outside of group_context block to ensure it's always available
        if isinstance(crew_config, dict) and "execution_id" not in crew_config:
            crew_config["execution_id"] = execution_id
            logger.info(
                f"[ProcessCrewExecutor] Added execution_id to crew_config (fallback): {execution_id}"
            )

        # CRITICAL: Set KASAL_EXECUTION_ID in parent BEFORE spawning
        # This ensures the child process inherits it and psutil can see it
        old_kasal_exec_id = os.environ.get("KASAL_EXECUTION_ID")
        os.environ["KASAL_EXECUTION_ID"] = execution_id
        logger.info(
            f"[ProcessCrewExecutor] Set KASAL_EXECUTION_ID={execution_id} for subprocess inheritance"
        )

        # Lakebase is NOT propagated through the environment: the child reads
        # the same configuration (the Lakebase config row / the Apps resource
        # binding) and re-activates it itself (activate_lakebase_in_subprocess).
        # Mutating os.environ here raced every other concurrent spawn.

        try:
            # Create a direct Process instead of using ProcessPoolExecutor
            # This gives us full control over the process lifecycle
            process = self._ctx.Process(
                target=self._run_crew_wrapper,
                args=(
                    execution_id,
                    crew_config,
                    inputs,
                    group_context,
                    result_queue,
                    log_queue,
                ),
            )

            run_admission.claim_start(execution_id)  # a stop since admission wins
            self._running_processes[execution_id] = process

            # Start the process. The run clock starts here, not before the
            # run was admitted: time spent queued is not run time.
            process.start()
            deadline = run_deadline(timeout)
            logger.info(f"Started process {process.pid} for execution {execution_id}")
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

        # Start a background task to relay live events (LLM token chunks +
        # task/tool/LLM lifecycle trace frames) from the subprocess to the
        # main process for real-time SSE. Created before the try so the
        # finally below can always reference it.
        from src.services.execution.event_pipe import relay_execution_events

        relay_task = asyncio.create_task(
            relay_execution_events(log_queue, execution_id, group_context)
        )

        try:
            # Wait for the child to exit while reading its result: joining
            # first would deadlock on a result larger than the pipe buffer.
            # See services/execution/run_wait.py.
            drained_result = await collect_result(process, result_queue, deadline)

            # The child has exited, so everything it wrote is already in the
            # queue. Append a parent-side EOF so the relay drains the final
            # frames and stops deterministically (no grace-timeout burn even
            # when the child was killed before sending its own sentinel).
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

            # Process logs from crew.log file and write to database
            # This reads the crew.log file after execution to capture ALL logs
            await self._process_log_queue(log_queue, execution_id, group_context)

            # Determine status based on process exit code
            # Exit codes: -15 (SIGTERM), -9 (SIGKILL) = terminated/stopped; None
            # = reaped by a stop's fallback (the handle never sees the code).
            #            0 = normal completion, >0 = error/failure
            if process.exitcode in [-15, -9, None]:
                # Process was terminated (stopped by user)
                logger.info(
                    f"Process {process.pid} was terminated (exit code {process.exitcode})"
                )
                result = {
                    "status": "STOPPED",
                    "execution_id": execution_id,
                    "message": "Execution was stopped by user",
                    "exit_code": process.exitcode,
                }
            elif drained_result:
                # Result was pre-drained from queue by background thread (avoids pipe deadlock)
                result = drained_result[0]
            elif not result_queue.empty():
                # Fallback: result wasn't drained yet, read now
                result = result_queue.get_nowait()
                logger.info(
                    f"Process {process.pid} completed with result status: {result.get('status', 'UNKNOWN')}"
                )
            elif process.exitcode == 0:
                # Process completed normally but no result in queue
                result = {
                    "status": "COMPLETED",
                    "execution_id": execution_id,
                    "message": "Process completed successfully",
                }
            else:
                # Process failed with error
                logger.warning(
                    f"Process {process.pid} exited with error code {process.exitcode}"
                )
                result = {
                    "status": "FAILED",
                    "execution_id": execution_id,
                    "error": f"Process exited with code {process.exitcode}",
                    "exit_code": process.exitcode,
                }

            # Update metrics based on result
            if result.get("status") == "COMPLETED":
                self._metrics["completed_executions"] += 1
            elif result.get("status") == "STOPPED":
                self._metrics["terminated_executions"] += 1
            else:
                self._metrics["failed_executions"] += 1

            duration = (datetime.now() - start_time).total_seconds()
            logger.info(
                f"Process {process.pid} execution {execution_id} finished in {duration:.2f}s with status {result.get('status', 'UNKNOWN')}"
            )

            return result

        except asyncio.TimeoutError:
            logger.error(
                f"Process execution {execution_id} timed out after {timeout} seconds"
            )
            # Try to terminate the process
            await self.terminate_execution(execution_id)
            self._metrics["failed_executions"] += 1
            return {
                "status": "TIMEOUT",
                "execution_id": execution_id,
                "error": f"Execution timed out after {timeout} seconds",
            }

        except Exception as e:
            logger.error(f"Process execution {execution_id} failed: {e}")
            self._metrics["failed_executions"] += 1
            return {"status": "FAILED", "execution_id": execution_id, "error": str(e)}

        finally:
            self._metrics["active_executions"] -= 1

            # CRITICAL: Terminate the process to prevent zombie processes.
            # Only the tree this executor started is touched — the tracked
            # Process and its own descendants, never a host-wide scan.
            tracked = self._running_processes.pop(execution_id, None)
            if tracked is not None:
                try:
                    await asyncio.to_thread(terminate_process_tree, tracked)
                except Exception as e:
                    logger.error(f"Error terminating process for {execution_id}: {e}")

            # The event relay must be finished before log_queue closes —
            # error paths (timeout/exception) skip the graceful drain above.
            if not relay_task.done():
                relay_task.cancel()
                try:
                    await relay_task
                except asyncio.CancelledError:
                    pass
                except Exception as relay_err:
                    logger.debug("Event relay error on cancel: %s", relay_err)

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
            # cancel_join_thread avoids blocking if the feeder still has
            # un-flushed data (the result has already been drained by now).
            queue.cancel_join_thread()
            queue.close()
            queue.join_thread()
        except Exception as e:
            logger.debug(f"[ProcessCrewExecutor] Error closing queue: {e}")

    async def _process_log_queue(
        self, log_queue: Any, execution_id: str, group_context: Any = None
    ) -> None:
        """
        Read crew.log file and write logs for the execution to the database.
        This is a better approach than using queues since it captures ALL logs.

        Args:
            log_queue: Not used anymore, kept for compatibility
            execution_id: The execution ID for logging
            group_context: Optional group context for multi-tenant isolation
        """
        logger.info(
            f"[ProcessCrewExecutor] [DEBUG] Starting _process_log_queue for {execution_id}"
        )
        logger.info(
            f"[ProcessCrewExecutor] Processing logs from crew.log for {execution_id}"
        )

        from pathlib import Path

        from src.services.execution.run_shutdown import ingest_run_logs

        await ingest_run_logs(
            execution_id,
            filename="crew.log",
            default_log_dir=Path(__file__).parent.parent.parent / "logs",
            group_context=group_context,
            logger_for_run=logger,
            executor_name="ProcessCrewExecutor",
            failure_level=logging.ERROR,
        )

    async def terminate_execution(self, execution_id: str) -> bool:
        """
        Forcefully terminate a running execution process.

        A run still queued for a slot is removed from the queue and never
        spawns. Otherwise stops the tracked Process and its own descendants.
        When the handle is no longer tracked, falls back to this server's
        descendants whose ``KASAL_EXECUTION_ID`` equals ``execution_id``
        exactly. It never scans processes this server did not start.

        Args:
            execution_id: The execution to terminate

        Returns:
            True if terminated, False if not found or still alive
        """
        if run_admission.cancel_waiting(execution_id):
            return True

        terminated = False

        process = self._running_processes.pop(execution_id, None)
        if process is not None:
            try:
                logger.info(
                    f"Terminating process {process.pid} for execution {execution_id}"
                )
                terminated = await asyncio.to_thread(
                    terminate_process_tree, process, grace_timeout=0.5
                )
            except Exception as e:
                logger.error(f"Error terminating process for {execution_id}: {e}")

        if not terminated:
            logger.info(
                f"[ProcessCrewExecutor] {execution_id} not tracked; checking this "
                f"server's own subprocesses"
            )
            try:
                terminated = (
                    await asyncio.to_thread(terminate_owned_processes, execution_id) > 0
                )
            except Exception as e:
                logger.error(
                    f"[ProcessCrewExecutor] Error terminating owned processes: {e}"
                )

        if terminated:
            self._metrics["terminated_executions"] += 1

        return terminated

    def get_metrics(self) -> Dict[str, Any]:
        """
        Get executor metrics.

        Returns:
            Dictionary of metrics
        """
        return self._metrics.copy()

    def shutdown(self, wait: bool = True) -> None:
        """
        Shutdown the process executor and terminate all running processes.

        Args:
            wait: Whether to wait for processes to terminate
        """
        logger.info("Shutting down ProcessCrewExecutor")

        # Terminate every tracked process together with its own descendants.
        # Nothing else: other children of this server (flow runs, MCP servers)
        # are not this executor's to stop.
        for execution_id, process in list(self._running_processes.items()):
            try:
                logger.info(
                    f"Terminating process {process.pid} for execution {execution_id}"
                )
                terminate_process_tree(process, wait=wait)
            except Exception as e:
                logger.error(f"Error terminating process for {execution_id}: {e}")

        self._running_processes.clear()

        logger.info(
            f"ProcessCrewExecutor shutdown complete. Final metrics: {self.get_metrics()}"
        )

    def __enter__(self) -> "ProcessCrewExecutor":
        """Context manager entry."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> Literal[False]:
        """Context manager exit."""
        self.shutdown(wait=True)
        return False


# Global instance
process_crew_executor = ProcessCrewExecutor()
