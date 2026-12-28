"""KasalDBSpanExporter: batch writes, shutdown and force_flush."""

import contextlib
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

from src.services.otel_tracing.db_exporter import KasalDBSpanExporter


class TestWriteBatch:
    """Tests for the _write_batch method (async DB writes via smart session).

    _write_batch uses routed_scoped_session() + create_and_run_loop() to
    write traces to whichever DB is configured (local or Lakebase).
    """

    def _make_exporter(self):
        with patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"):
            exporter = KasalDBSpanExporter(job_id="job-write")
        return exporter

    def _make_record(self, **overrides):
        """Build a minimal trace record dict."""
        defaults = {
            "job_id": "job-write",
            "event_source": "agent",
            "event_context": "task",
            "event_type": "task_started",
            "output": {"content": "result"},
            "trace_metadata": {},
            "span_id": "0000000000000001",
            "trace_id": "0000000000000002",
            "parent_span_id": None,
            "span_name": "test.span",
            "status_code": "OK",
            "duration_ms": 100,
        }
        defaults.update(overrides)
        return defaults

    def _mock_write_batch(
        self, exporter, records, mock_trace_cls=None, mock_logger=None
    ):
        """Run _write_batch with mocked routed_scoped_session and create_and_run_loop.

        Instead of actually running an event loop, we execute the async
        coroutine inline by using AsyncMock for the session.
        """
        import asyncio

        mock_session = AsyncMock()

        # create_and_run_loop receives a coroutine — execute it in a test loop
        def fake_create_and_run_loop(coro):
            loop = asyncio.new_event_loop()
            try:
                return loop.run_until_complete(coro)
            finally:
                loop.close()

        # _write_batch uses local imports: `from src.db.session import routed_scoped_session`
        # and `from src.db.loop_operations import create_and_run_loop`.
        # Patch at the source module so the local import picks up the mock.
        patches = [
            patch(
                "src.db.session.routed_scoped_session",
                return_value=AsyncMock(
                    __aenter__=AsyncMock(return_value=mock_session),
                    __aexit__=AsyncMock(return_value=False),
                ),
            ),
            patch(
                "src.db.loop_operations.create_and_run_loop",
                side_effect=fake_create_and_run_loop,
            ),
        ]
        if mock_trace_cls is not None:
            patches.append(
                patch(
                    "src.models.execution_trace.ExecutionTrace",
                    mock_trace_cls,
                )
            )
        if mock_logger is not None:
            patches.append(
                patch("src.services.otel_tracing.db_exporter.logger", mock_logger)
            )

        with contextlib.ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            exporter._write_batch(records)

        return mock_session

    def test_successful_write_calls_session_add_and_commit(self):
        """session.add is called for each record and commit is awaited."""
        exporter = self._make_exporter()
        records = [self._make_record()]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        mock_session = self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls
        )

        mock_session.add.assert_called_once()
        mock_session.commit.assert_awaited_once()

    def test_session_exception_triggers_error_log(self):
        """An exception during session.commit logs error."""
        exporter = self._make_exporter()
        records = [self._make_record()]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        mock_logger = MagicMock()

        mock_session = AsyncMock()
        mock_session.commit = AsyncMock(side_effect=RuntimeError("commit failed"))

        import asyncio

        def fake_create_and_run_loop(coro):
            loop = asyncio.new_event_loop()
            try:
                return loop.run_until_complete(coro)
            finally:
                loop.close()

        with (
            patch(
                "src.db.session.routed_scoped_session",
                return_value=AsyncMock(
                    __aenter__=AsyncMock(return_value=mock_session),
                    __aexit__=AsyncMock(return_value=False),
                ),
            ),
            patch(
                "src.db.loop_operations.create_and_run_loop",
                side_effect=fake_create_and_run_loop,
            ),
            patch(
                "src.models.execution_trace.ExecutionTrace",
                mock_trace_cls,
            ),
            patch(
                "src.services.otel_tracing.db_exporter.logger",
                mock_logger,
            ),
        ):
            exporter._write_batch(records)

        mock_logger.error.assert_called()

    def test_write_successful_creates_execution_trace(self):
        """Successful write creates ExecutionTrace model instances."""
        exporter = self._make_exporter()
        records = [self._make_record()]

        mock_trace_instance = MagicMock()
        mock_trace_cls = MagicMock(return_value=mock_trace_instance)
        mock_session = self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls
        )

        mock_trace_cls.assert_called_once()
        call_kwargs = mock_trace_cls.call_args.kwargs
        assert call_kwargs["job_id"] == "job-write"
        assert call_kwargs["event_source"] == "agent"
        assert call_kwargs["event_context"] == "task"
        assert call_kwargs["event_type"] == "task_started"
        mock_session.add.assert_called_once_with(mock_trace_instance)
        mock_session.commit.assert_awaited_once()

    def test_write_record_exception_logs_error_but_continues(self):
        """Exception during individual record processing logs error and continues."""
        exporter = self._make_exporter()
        records = [self._make_record()]

        mock_trace_cls = MagicMock(side_effect=RuntimeError("model creation failed"))
        mock_logger = MagicMock()
        self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls, mock_logger=mock_logger
        )

        mock_logger.error.assert_called()

    def test_write_empty_output(self):
        """Record with empty output should produce cleaned == {}."""
        exporter = self._make_exporter()
        records = [self._make_record(output={})]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        self._mock_write_batch(exporter, records, mock_trace_cls=mock_trace_cls)

        call_kwargs = mock_trace_cls.call_args.kwargs
        assert call_kwargs["output"] == {}

    def test_write_zero_written_warning(self):
        """When all records fail, warning is logged about 0 written."""
        exporter = self._make_exporter()
        records = [self._make_record(), self._make_record()]

        mock_trace_cls = MagicMock(side_effect=RuntimeError("all fail"))
        mock_logger = MagicMock()
        self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls, mock_logger=mock_logger
        )

        warning_calls = [str(c) for c in mock_logger.warning.call_args_list]
        assert any("0/2" in c for c in warning_calls)

    def test_write_partial_success(self):
        """First record succeeds, second fails."""
        exporter = self._make_exporter()
        records = [self._make_record(), self._make_record()]

        call_count = 0

        def trace_side_effect(**kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise RuntimeError("second record fails")
            return MagicMock()

        mock_trace_cls = MagicMock(side_effect=trace_side_effect)
        mock_session = self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls
        )

        mock_session.commit.assert_awaited_once()

    def test_write_batch_with_uuid_in_output(self):
        """UUIDEncoder should handle UUID objects in output dict."""
        exporter = self._make_exporter()
        test_uuid = UUID("abcdef12-3456-7890-abcd-ef1234567890")
        records = [self._make_record(output={"content": "test", "id": test_uuid})]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        self._mock_write_batch(exporter, records, mock_trace_cls=mock_trace_cls)

        call_kwargs = mock_trace_cls.call_args.kwargs
        assert call_kwargs["output"]["id"] == "abcdef12-3456-7890-abcd-ef1234567890"

    def test_write_batch_record_fields_passed_correctly(self):
        """Verify all record fields are correctly passed to ExecutionTrace."""
        exporter = self._make_exporter()
        records = [
            self._make_record(
                group_id="grp-1",
                group_email="user@example.com",
            )
        ]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        self._mock_write_batch(exporter, records, mock_trace_cls=mock_trace_cls)

        call_kwargs = mock_trace_cls.call_args.kwargs
        assert call_kwargs["job_id"] == "job-write"
        assert call_kwargs["event_source"] == "agent"
        assert call_kwargs["event_context"] == "task"
        assert call_kwargs["event_type"] == "task_started"
        assert call_kwargs["trace_metadata"] == {}
        assert call_kwargs["span_id"] == "0000000000000001"
        assert call_kwargs["trace_id"] == "0000000000000002"
        assert call_kwargs["parent_span_id"] is None
        assert call_kwargs["span_name"] == "test.span"
        assert call_kwargs["status_code"] == "OK"
        assert call_kwargs["duration_ms"] == 100
        assert call_kwargs["group_id"] == "grp-1"
        assert call_kwargs["group_email"] == "user@example.com"

    def test_write_written_logs_info(self):
        """When at least one record is written, info log is emitted."""
        exporter = self._make_exporter()
        records = [self._make_record(), self._make_record()]

        mock_trace_cls = MagicMock(return_value=MagicMock())
        mock_logger = MagicMock()
        self._mock_write_batch(
            exporter, records, mock_trace_cls=mock_trace_cls, mock_logger=mock_logger
        )

        info_calls = [str(c) for c in mock_logger.info.call_args_list]
        assert any("2/2" in c for c in info_calls)


class TestShutdown:
    """Tests for the shutdown() method."""

    def _make_exporter(self):
        with (
            patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"),
            patch("sqlalchemy.orm.sessionmaker", create=True),
            patch("sqlalchemy.create_engine", create=True),
            patch("src.config.settings.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
            exporter = KasalDBSpanExporter(job_id="job-shutdown")
        return exporter

    def test_shutdown_calls_executor_shutdown(self):
        exporter = self._make_exporter()
        mock_executor = MagicMock()
        exporter._executor = mock_executor

        exporter.shutdown()

        mock_executor.shutdown.assert_called_once_with(wait=True, cancel_futures=False)

    def test_shutdown_logs_total_exported(self):
        exporter = self._make_exporter()
        exporter._executor = MagicMock()
        exporter._total_exported = 42

        with patch("src.services.otel_tracing.db_exporter.logger") as mock_logger:
            exporter.shutdown()
            info_calls = [str(c) for c in mock_logger.info.call_args_list]
            assert any("42" in c for c in info_calls)

    def test_shutdown_waits_for_pending_writes(self):
        """Verify shutdown uses wait=True, cancel_futures=False so pending
        trace writes are not dropped."""
        exporter = self._make_exporter()
        mock_executor = MagicMock()
        exporter._executor = mock_executor
        mock_engine = MagicMock()
        exporter._sync_engine = mock_engine

        exporter.shutdown()

        # The executor.shutdown is called inside the _do_shutdown thread
        # with wait=True and cancel_futures=False
        mock_executor.shutdown.assert_called_once_with(wait=True, cancel_futures=False)

    def test_shutdown_timeout(self):
        """Verify that the 10-second timeout mechanism works: if the thread
        pool shutdown takes too long, the method logs a warning and returns
        instead of blocking forever."""
        exporter = self._make_exporter()
        mock_engine = MagicMock()
        exporter._sync_engine = mock_engine

        # Make executor.shutdown block indefinitely so the timeout fires
        import threading

        block_event = threading.Event()

        def blocking_shutdown(**kwargs):
            # Block until the test signals us (never, in this case)
            block_event.wait(timeout=30)

        mock_executor = MagicMock()
        mock_executor.shutdown.side_effect = blocking_shutdown
        exporter._executor = mock_executor

        with patch("src.services.otel_tracing.db_exporter.logger") as mock_logger:
            # Use a very short timeout to avoid slowing down tests.
            # We monkey-patch the timeout value inside the shutdown method
            # by patching threading.Event.wait to simulate timeout expiry.
            original_event_wait = threading.Event.wait

            def fast_wait(self_event, timeout=None):
                # The _do_shutdown thread's Event.set() call — let it pass
                # The main thread's shutdown_done.wait(timeout=10.0) — return False (timed out)
                # Distinguish: _do_shutdown sets the event; main thread waits on it.
                # We intercept waits with timeout=10.0 (the main wait) and return False.
                if timeout == 10.0:
                    return False  # Simulate timeout
                return original_event_wait(self_event, timeout=timeout)

            with patch.object(threading.Event, "wait", fast_wait):
                exporter.shutdown()

            # Verify that the timeout warning was logged
            warning_calls = [str(c) for c in mock_logger.warning.call_args_list]
            assert any(
                "timed out" in c.lower() for c in warning_calls
            ), f"Expected timeout warning in: {warning_calls}"

        # Unblock the thread so it doesn't leak
        block_event.set()


class TestForceFlush:
    """Tests for the force_flush() method."""

    def _make_exporter(self):
        with (
            patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"),
            patch("sqlalchemy.orm.sessionmaker", create=True),
            patch("sqlalchemy.create_engine", create=True),
            patch("src.config.settings.settings") as mock_settings,
        ):
            mock_settings.DATABASE_URI = "sqlite+aiosqlite:///:memory:"
            exporter = KasalDBSpanExporter(job_id="job-flush")
        return exporter

    def test_force_flush_returns_true(self):
        exporter = self._make_exporter()
        assert exporter.force_flush() is True

    def test_force_flush_with_custom_timeout(self):
        exporter = self._make_exporter()
        assert exporter.force_flush(timeout_millis=5000) is True

    def test_force_flush_default_timeout(self):
        exporter = self._make_exporter()
        assert exporter.force_flush(timeout_millis=30000) is True


class TestForceFlushAdditionalCases:
    """PERF-032 regression: force_flush was a no-op, so BatchSpanProcessor's
    shutdown flush had no real guarantee and backed-up queues dropped traces."""

    def _exporter(self):
        with patch("src.services.otel_tracing.db_exporter.ThreadPoolExecutor"):
            exporter = KasalDBSpanExporter("job-ff")
        return exporter

    def test_force_flush_waits_for_queued_writes(self):
        exporter = self._exporter()
        barrier_future = MagicMock()
        exporter._executor = MagicMock()
        exporter._executor.submit.return_value = barrier_future

        assert exporter.force_flush(timeout_millis=5000) is True
        exporter._executor.submit.assert_called_once()
        barrier_future.result.assert_called_once_with(timeout=5.0)

    def test_force_flush_returns_false_on_timeout(self):
        import concurrent.futures as cf

        exporter = self._exporter()
        barrier_future = MagicMock()
        barrier_future.result.side_effect = cf.TimeoutError()
        exporter._executor = MagicMock()
        exporter._executor.submit.return_value = barrier_future

        assert exporter.force_flush(timeout_millis=100) is False

    def test_force_flush_after_shutdown_is_noop_success(self):
        exporter = self._exporter()
        exporter._shutdown = True
        exporter._executor = MagicMock()

        assert exporter.force_flush() is True
        exporter._executor.submit.assert_not_called()

    def test_force_flush_real_pool_drains_pending_work(self):
        """End-to-end: a slow queued write completes before force_flush returns."""
        import threading

        exporter = KasalDBSpanExporter("job-ff-real", max_workers=1)
        done = threading.Event()

        def slow_write():
            import time

            time.sleep(0.2)
            done.set()

        exporter._executor.submit(slow_write)
        assert exporter.force_flush(timeout_millis=5000) is True
        assert done.is_set()  # everything queued before the barrier finished
        exporter.shutdown()
