"""ComposerCall: the live composer's llm_call — streaming fallback and trace rows."""

import asyncio
from types import SimpleNamespace

import pytest

from src.services.a2ui.composer_call import ComposerCall

MESSAGES = [{"role": "user", "content": "build me a dashboard"}]
NO_RUN = SimpleNamespace(execution_id=None, group_context=None)


class _LLM:
    """Replies in order; an exception in the list is raised instead."""

    def __init__(self, replies, stream=True):
        self.replies = list(replies)
        self.stream = stream
        self.streamed = []

    def call(self, messages):
        self.streamed.append(self.stream)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class _StuckStreaming(_LLM):
    """An LLM whose ``stream`` cannot be switched off once set."""

    def __setattr__(self, name, value):
        if name == "stream" and "stream" in self.__dict__:
            raise AttributeError("stream is read-only")
        super().__setattr__(name, value)


@pytest.fixture
def loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


def test_a_failed_streamed_call_is_retried_without_streaming(loop):
    llm = _LLM([RuntimeError("stream broke"), "surface"])

    text = ComposerCall(llm, "m", NO_RUN, loop)(MESSAGES)

    assert text == "surface"
    assert llm.streamed == [True, False]


def test_a_failed_call_that_was_not_streaming_is_raised(loop):
    llm = _LLM([RuntimeError("model down")], stream=False)

    with pytest.raises(RuntimeError, match="model down"):
        ComposerCall(llm, "m", NO_RUN, loop)(MESSAGES)


def test_an_llm_that_cannot_stop_streaming_is_still_retried(loop):
    llm = _StuckStreaming([RuntimeError("stream broke"), "surface"])

    text = ComposerCall(llm, "m", NO_RUN, loop)(MESSAGES)

    assert text == "surface"
    assert llm.streamed == [True, True]


def test_each_call_files_a_request_and_a_response_row(loop, monkeypatch):
    written = []

    async def _write(job_id, rows, **kwargs):
        written.append((job_id, rows))

    monkeypatch.setattr("src.services.trace.writer.write_rows", _write)
    run = SimpleNamespace(execution_id="exec-1", group_context=None)
    call = ComposerCall(_LLM(["surface"], stream=False), "m", run, loop)

    call(MESSAGES)
    loop.run_until_complete(asyncio.sleep(0.05))

    assert [(job, [row[0] for row in rows]) for job, rows in written] == [
        ("exec-1", ["llm_call", "llm_response"])
    ]
    assert call.attempts == 1


@pytest.mark.filterwarnings("ignore:coroutine .* was never awaited:RuntimeWarning")
def test_a_closed_loop_costs_the_rows_not_the_surface(monkeypatch):
    async def _write(job_id, rows, **kwargs):
        return None

    monkeypatch.setattr("src.services.trace.writer.write_rows", _write)
    closed = asyncio.new_event_loop()
    closed.close()
    run = SimpleNamespace(execution_id="exec-1", group_context=None)

    text = ComposerCall(_LLM(["surface"], stream=False), "m", run, closed)(MESSAGES)

    assert text == "surface"
