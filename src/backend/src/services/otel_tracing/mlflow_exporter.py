"""KasalMLflowSpanExporter — exports OTel spans to MLflow as structured traces.

Receives completed ReadableSpan objects from the OTel pipeline, buffers them
per execution, pairs start/end events into duration spans, and constructs
MLflow traces via the MlflowClient imperative API on flush.

Event pairing:
    OTelEventBridge emits instant spans (start==end) for each CrewAI event.
    Events come in start/end pairs (e.g. crew_started/crew_completed,
    task_started/task_completed). The exporter pairs these to create duration
    spans in MLflow. Unpaired events become instant spans.

Hierarchy:
    crew_execution (root, full duration)
    ├── agent:Researcher (duration)
    │   ├── task:Research Topic (duration)
    │   │   ├── llm_call (duration/instant)
    │   │   ├── tool:WebSearch (duration)
    │   │   └── memory_write (instant)
    │   └── task:Write Article
    └── agent:Writer

Buffering strategy:
    Each exporter instance is scoped to ONE execution (crew or flow).
    All spans are buffered in a single flat list (NOT keyed by OTel trace_id,
    since flow-level events get unique trace_ids different from crew events).
    Flush triggers:
    - crew_completed: for crew-only executions
    - flow_completed: for flow executions (waits for all crews to finish)
    - shutdown()/force_flush(): final safety net
"""

import logging
import threading
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

from src.services.otel_tracing.mlflow_span_pairing import (
    _AGENT_EVENTS,
    _CREW_EVENTS,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _END_TO_STARTS as _END_TO_STARTS,
)
from src.services.otel_tracing.mlflow_span_pairing import _EVENT_PAIRS as _EVENT_PAIRS
from src.services.otel_tracing.mlflow_span_pairing import (
    _TASK_EVENTS,
    _as_chat_outputs,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _build_pairing_key as _build_pairing_key,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _build_span_name as _build_span_name,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _extract_agent_name as _extract_agent_name,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _extract_span_attrs as _extract_span_attrs,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _extract_span_outputs as _extract_span_outputs,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _extract_task_name as _extract_task_name,
)
from src.services.otel_tracing.mlflow_span_pairing import (
    _InstantSpan,
    _PairedSpan,
    _span_type_for,
    _trace_items,
    pair_events,
)
from src.services.otel_tracing.mlflow_trace_tree import (
    _leaf_parent_id,
    _SpanSpec,
    _TraceItem,
    _TraceTree,
)

if TYPE_CHECKING:
    from mlflow.tracking import MlflowClient

logger = logging.getLogger(__name__)


class KasalMLflowSpanExporter(SpanExporter):
    """Export OTel spans to MLflow as structured traces via MlflowClient.

    Buffers ALL spans for this execution in a single flat list.  For crew
    executions, flush triggers on ``crew_completed``.  For flow executions
    (detected by seeing a ``flow_started`` or ``flow_created`` event), flush
    waits for ``flow_completed``.  ``shutdown()`` and ``force_flush()`` act
    as safety nets to flush remaining buffers.

    Args:
        job_id: Execution/job ID for logging.
        mlflow_result: MlflowSetupResult with experiment_id and tracing_ready.
        group_context: Optional group context for tenant isolation.
    """

    def __init__(
        self,
        job_id: str,
        mlflow_result: Any,
        group_context: Any = None,
    ):
        self._job_id = job_id
        self._mlflow_result = mlflow_result
        self._group_context = group_context
        self._lock = threading.Lock()

        # Single flat buffer — all spans for this execution
        self._buffer: List[ReadableSpan] = []
        self._flushed = False
        # Track whether this is a flow execution (detected from events)
        self._is_flow = False

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        """Buffer spans and trigger flush on completion events."""
        should_flush = False

        with self._lock:
            for span in spans:
                # Only buffer spans from our event bridge (have kasal.event_type).
                # Skip instrumentor spans — they lack this attribute and would
                # produce empty traces on shutdown flush.
                attrs = dict(span.attributes) if span.attributes else {}
                event_type = str(attrs.get("kasal.event_type", ""))
                if not event_type:
                    continue

                self._buffer.append(span)
                logger.debug(
                    f"[OTel-MLflow][{self._job_id}] Buffered span: "
                    f"event_type={event_type}, name={span.name}, "
                    f"buffer_size={len(self._buffer)}, is_flow={self._is_flow}"
                )

                # Detect flow context
                if event_type in ("flow_started", "flow_created"):
                    if not self._is_flow:
                        logger.info(
                            f"[OTel-MLflow][{self._job_id}] Detected flow context"
                        )
                    self._is_flow = True

                # Determine flush trigger:
                # - For flows: only flow_completed triggers flush
                # - For crews: crew_completed triggers flush
                if not self._flushed:
                    if self._is_flow and event_type == "flow_completed":
                        should_flush = True
                        logger.info(
                            f"[OTel-MLflow][{self._job_id}] Flow completed — "
                            f"triggering flush ({len(self._buffer)} spans)"
                        )
                    elif not self._is_flow and event_type == "crew_completed":
                        should_flush = True
                        logger.info(
                            f"[OTel-MLflow][{self._job_id}] Crew completed — "
                            f"triggering flush ({len(self._buffer)} spans)"
                        )

        if should_flush:
            # Flush SYNCHRONOUSLY (inline on the span-ending thread), NOT on a
            # background thread. This exporter runs in a crew/flow subprocess that
            # tears down immediately after the completion event; a flush submitted
            # to a ThreadPoolExecutor was killed mid-upload before the trace landed,
            # so the experiment never received a single kasal trace. Building the
            # trace inline here costs a few seconds on the (already-finished) crew's
            # thread but guarantees the trace is uploaded before teardown.
            self._flush()

        return SpanExportResult.SUCCESS

    def _flush(self) -> None:
        """Construct and send MLflow trace from buffered spans."""
        with self._lock:
            if self._flushed:
                return
            self._flushed = True
            spans = list(self._buffer)
            self._buffer.clear()

        if not spans:
            return

        try:
            # Sort by start_time
            spans.sort(key=lambda s: s.start_time or 0)

            # Pair start/end events into duration spans
            paired, instants = self._pair_events(spans)

            # Build MLflow trace
            self._build_mlflow_trace(paired, instants, spans)

            logger.info(
                f"[OTel-MLflow][{self._job_id}] Flushed trace: "
                f"{len(paired)} paired + {len(instants)} instant spans "
                f"(from {len(spans)} raw spans, flow={self._is_flow})"
            )
        except Exception as e:
            logger.error(
                f"[OTel-MLflow][{self._job_id}] Error flushing trace: {e}",
                exc_info=True,
            )

    def _pair_events(
        self, spans: List[ReadableSpan]
    ) -> Tuple[List[_PairedSpan], List[_InstantSpan]]:
        """Match *_started/*_completed events into duration pairs (see :func:`pair_events`)."""
        return pair_events(spans)

    def _derive_root_io(
        self,
        paired: List[_PairedSpan],
    ) -> Tuple[Optional[str], Optional[str]]:
        """Best-effort (request, response) for the root span.

        The root span should read prompt -> response like a normal MLflow
        trace, not the exporter's bookkeeping. The crew/flow kickoff inputs
        are stamped as ``kasal.extra.inputs`` and the final result as
        ``kasal.output_content`` (-> outputs["content"]) by the event bridge.

        Request resolution: crew/flow kickoff inputs if meaningful, else the
        earliest task's prompt/name. Response resolution: crew/flow completion
        output, else the latest task output.
        """
        request: Optional[str] = None
        response: Optional[str] = None
        crew_inputs: Optional[str] = None

        root_evts = ("flow_started", "crew_started")
        for p in paired:
            if p.event_type in root_evts:
                content = p.outputs.get("content")
                if content and response is None:
                    response = str(content)[:8000]
                inp = p.attributes.get("kasal.extra.inputs")
                if inp and str(inp) not in ("{}", "None", "") and crew_inputs is None:
                    crew_inputs = str(inp)[:8000]

        if crew_inputs:
            request = crew_inputs
        else:
            # Earliest task carries the closest thing to "what was asked".
            task_spans = sorted(
                [p for p in paired if p.event_type == "task_started"],
                key=lambda p: p.start_time,
            )
            for p in task_spans:
                req = (
                    p.attributes.get("kasal.extra.task_prompt")
                    or p.attributes.get("kasal.extra.task_name")
                    or p.task_name
                )
                if req:
                    request = str(req)[:8000]
                    break

        # Fallback response: latest task output if no crew/flow output present.
        if response is None:
            with_content = sorted(
                [p for p in paired if p.outputs.get("content")],
                key=lambda p: p.end_time,
            )
            if with_content:
                response = str(with_content[-1].outputs.get("content"))[:8000]

        return request, response

    def _determine_hierarchy_level(self, event_type: str) -> str:
        """Determine hierarchy level: 'crew', 'agent', 'task', or 'leaf'."""
        if event_type in _CREW_EVENTS:
            return "crew"
        if event_type in _AGENT_EVENTS:
            return "agent"
        if event_type in _TASK_EVENTS:
            return "task"
        return "leaf"

    def _create_mlflow_span(
        self,
        client: Any,
        trace_id: str,
        parent_id: str,
        spec: _SpanSpec,
    ) -> Optional[str]:
        """Create an MLflow span (typed) and return its span_id."""
        try:
            start_kwargs: Dict[str, Any] = {
                "name": spec.name,
                "trace_id": trace_id,
                "parent_id": parent_id,
                "start_time_ns": spec.start_time,
                "span_type": spec.span_type,
            }
            if spec.inputs:
                start_kwargs["inputs"] = spec.inputs
            child = client.start_span(**start_kwargs)
            end_kwargs: Dict[str, Any] = {
                "trace_id": trace_id,
                "span_id": child.span_id,
                "end_time_ns": spec.end_time,
                "status": spec.status,
            }
            if spec.outputs:
                end_kwargs["outputs"] = spec.outputs
            if spec.attributes:
                end_kwargs["attributes"] = spec.attributes
            client.end_span(**end_kwargs)
            span_id: Optional[str] = child.span_id
            return span_id
        except Exception as e:
            logger.debug(
                f"[OTel-MLflow][{self._job_id}] Error creating span '{spec.name}': {e}"
            )
            return None

    def _build_mlflow_trace(
        self,
        paired: List[_PairedSpan],
        instants: List[_InstantSpan],
        all_spans: List[ReadableSpan],
    ) -> None:
        """Create MLflow trace with proper hierarchy using MlflowClient.

        Hierarchy:
            root (crew_execution)
            ├── agent:Researcher (duration)
            │   ├── task:Research Topic (duration)
            │   │   ├── llm_call (duration/instant)
            │   │   ├── tool:WebSearch (duration)
            │   │   ├── memory_retrieval (instant)
            │   │   └── memory_write (instant)
            │   └── task:Write Article
            └── agent:Writer
        """
        try:
            from mlflow.tracking import MlflowClient
        except ImportError:
            logger.warning(
                f"[OTel-MLflow][{self._job_id}] mlflow not installed, skipping trace export"
            )
            return

        client = MlflowClient()

        # Compute trace time boundaries
        start_times = [s.start_time for s in all_spans if s.start_time]
        end_times = [s.end_time or s.start_time for s in all_spans if s.start_time]
        if not start_times:
            return

        first_time = min(start_times)
        last_time = max(end_times) if end_times else first_time

        # Derive the real request/response so the root span reads
        # prompt -> response instead of the exporter's bookkeeping.
        root_request, root_response = self._derive_root_io(paired)
        root = self._start_root_trace(client, first_time, root_request)
        if root is None:
            return
        root_trace_id, root_span_id = root

        try:
            tree = _TraceTree(root_trace_id, root_span_id)
            items = _trace_items(paired, instants)
            self._create_agent_spans(client, tree, items)
            self._create_task_spans(client, tree, items)
            self._create_leaf_spans(client, tree, items)

            # End root trace. The response is the primary output so the trace
            # reads prompt -> response; the span-count summary is kept as
            # attributes (diagnostics), not as the output.
            trace_summary = {
                "paired_spans": len(paired),
                "instant_spans": len(instants),
                "total_otel_spans": len(all_spans),
                "agents": list(tree.agent_spans.keys()),
                "tasks": len(tree.task_spans),
            }
            client.end_trace(
                trace_id=root_trace_id,
                end_time_ns=last_time,
                outputs=(
                    {"response": root_response} if root_response else trace_summary
                ),
                attributes=trace_summary,
            )
            self._flush_async_trace_logging(root_trace_id)
        except Exception as e:
            logger.error(
                f"[OTel-MLflow][{self._job_id}] Error building MLflow trace: {e}",
                exc_info=True,
            )
            try:
                client.end_trace(
                    trace_id=root_trace_id,
                    end_time_ns=last_time,
                    status="ERROR",
                )
            except Exception as exc:
                logger.debug("Could not end root trace %s: %s", root_trace_id, exc)

    def _start_root_trace(
        self, client: "MlflowClient", first_time: int, root_request: Optional[str]
    ) -> Optional[Tuple[str, str]]:
        """Start the run's root trace; ``(trace_id, root span id)``, None on failure."""
        # Build trace inputs: the request is the primary input; job_id/group_id
        # are identifiers kept as trace attributes, not as the "input".
        trace_inputs: Dict[str, Any] = {}
        if root_request:
            trace_inputs["request"] = root_request
        trace_attributes: Dict[str, Any] = {"job_id": self._job_id}
        if self._group_context:
            gid = getattr(self._group_context, "primary_group_id", None)
            if gid:
                trace_attributes["group_id"] = str(gid)
        # If no request could be derived, fall back to identifiers as input so
        # the trace is never created with empty inputs.
        if not trace_inputs:
            trace_inputs = dict(trace_attributes)

        experiment_id = getattr(self._mlflow_result, "experiment_id", None)

        try:
            start_trace_kwargs: Dict[str, Any] = {
                "name": f"kasal:{self._job_id}",
                # Root of a crew/flow run renders as a top-level agent run.
                "span_type": "AGENT",
                "start_time_ns": first_time,
                "inputs": trace_inputs,
                "attributes": trace_attributes,
            }
            if experiment_id:
                start_trace_kwargs["experiment_id"] = str(experiment_id)

            root = client.start_trace(**start_trace_kwargs)
            from src.services.mlflow.session import tag_session

            tag_session(
                root,
                getattr(self._mlflow_result, "session_id", None),
                getattr(self._group_context, "group_email", None),
            )
            root_ids: Tuple[str, str] = (root.trace_id, root.span_id)
            return root_ids
        except Exception as e:
            logger.error(
                f"[OTel-MLflow][{self._job_id}] Failed to start MLflow trace: {e}",
                exc_info=True,
            )
            return None

    def _create_agent_spans(
        self, client: "MlflowClient", tree: _TraceTree, items: List[_TraceItem]
    ) -> None:
        """Pass 1: discover the agents and create their spans under the root.

        Scans ALL items to find agent names (tasks/leaves reference agents
        before the agent_execution event arrives); an agent's span covers every
        item that names it.
        """
        agent_info: Dict[str, _SpanSpec] = {}
        for item in items:
            agent = item.agent_name
            if not agent:
                continue
            info = agent_info.get(agent)
            if info is None:
                info = _SpanSpec(
                    name=f"agent:{agent}",
                    start_time=item.span.start_time,
                    end_time=item.span.end_time,
                    outputs={},
                    attributes={},
                    span_type="AGENT",
                )
                agent_info[agent] = info
            else:
                info.start_time = min(info.start_time, item.span.start_time)
                info.end_time = max(info.end_time, item.span.end_time)
            # Use agent-level event data if available (richer outputs)
            if self._determine_hierarchy_level(item.event_type) == "agent":
                info.outputs = item.span.outputs
                info.attributes = item.span.attributes
                info.status = item.span.status

        for agent, info in agent_info.items():
            span_id = self._create_mlflow_span(
                client, tree.trace_id, tree.root_span_id, info
            )
            if span_id:
                tree.agent_spans[agent] = span_id

    def _create_task_spans(
        self, client: "MlflowClient", tree: _TraceTree, items: List[_TraceItem]
    ) -> None:
        """Pass 2: create TASK spans under their agents, recording their time ranges."""
        for item in items:
            if self._determine_hierarchy_level(item.event_type) != "task":
                continue
            agent = item.agent_name
            task_key = (agent, item.task_name)
            if task_key in tree.task_spans:
                continue
            parent = tree.agent_spans.get(agent, tree.root_span_id)
            span_id = self._create_mlflow_span(
                client, tree.trace_id, parent, replace(item.span, span_type="CHAIN")
            )
            if span_id:
                tree.task_spans[task_key] = span_id
                tree.task_time_ranges[task_key] = (
                    item.span.start_time,
                    item.span.end_time,
                )

    def _create_leaf_spans(
        self, client: "MlflowClient", tree: _TraceTree, items: List[_TraceItem]
    ) -> None:
        """Pass 3: create LEAF spans (llm, tool, memory, etc.) under their parents."""
        for item in items:
            level = self._determine_hierarchy_level(item.event_type)
            if level in ("crew", "agent", "task"):
                continue

            parent_id = _leaf_parent_id(tree, item)
            span_type = _span_type_for(item.event_type)
            outputs = item.span.outputs
            # CHAT_MODEL/LLM spans render as a chat conversation in the MLflow
            # UI when their outputs are messages-shaped — wrap the captured
            # content as an assistant message.
            if span_type in ("CHAT_MODEL", "LLM"):
                chat_outputs = _as_chat_outputs((outputs or {}).get("content"))
                if chat_outputs:
                    outputs = chat_outputs

            self._create_mlflow_span(
                client,
                tree.trace_id,
                parent_id,
                replace(item.span, outputs=outputs, span_type=span_type),
            )

    def _flush_async_trace_logging(self, root_trace_id: str) -> None:
        """Flush the async trace-logging queue NOW (CRITICAL).

        mlflow_setup sets enable_async_logging(False), so end_trace should
        upload span data synchronously; this flush is a belt-and-suspenders
        no-op in that case. If async logging is ever on, end_trace writes the
        trace *info* synchronously but uploads the span-data artifact
        (traces.json) on a background thread that the subprocess can kill
        before it finishes, leaving a trace whose info is searchable but whose
        spans 404 (MlflowTraceDataNotFound). terminate=False keeps the queue
        alive so flow runs with multiple crews still export.
        """
        try:
            import mlflow

            mlflow.flush_trace_async_logging(terminate=False)
            logger.info(
                f"[OTel-MLflow][{self._job_id}] Flushed async trace logging "
                f"(trace_id={root_trace_id})"
            )
        except Exception as flush_err:
            logger.warning(
                f"[OTel-MLflow][{self._job_id}] Could not flush async trace "
                f"logging (span data may not persist): {flush_err}"
            )

    def shutdown(self) -> None:
        """Flush any remaining buffers and shutdown thread pool."""
        with self._lock:
            buf_size = len(self._buffer)
            flushed = self._flushed
            is_flow = self._is_flow

        logger.info(
            f"[OTel-MLflow][{self._job_id}] shutdown() called — "
            f"buffer_size={buf_size}, already_flushed={flushed}, is_flow={is_flow}"
        )

        # Flush remaining buffered spans if not already flushed (safety net for
        # executions that ended without a crew_completed/flow_completed event).
        has_remaining = buf_size > 0 and not flushed

        if has_remaining:
            try:
                self._flush()
            except Exception as e:
                logger.warning(
                    f"[OTel-MLflow][{self._job_id}] Error flushing on shutdown: {e}"
                )

        logger.info(f"[OTel-MLflow][{self._job_id}] shutdown() complete")

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        """Flush all remaining buffered spans."""
        with self._lock:
            has_remaining = bool(self._buffer) and not self._flushed

        if has_remaining:
            try:
                self._flush()
            except Exception as e:
                logger.warning(
                    f"[OTel-MLflow][{self._job_id}] Error in force_flush: {e}"
                )
        return True
