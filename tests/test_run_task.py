import multiprocessing
import signal
import time

import pytest

import main
from tests.handlers_for_tests import (
    BIG_RESULT_SIZE,
    BigResultHandler,
    CleanupHandler,
    DyingHandler,
    HangingHandler,
    NonDictHandler,
    NoneHandler,
    NotSerializableHandler,
    OkHandler,
    RaisingHandler,
)

# production on Linux uses "fork", macOS uses "spawn" -> test both
START_METHODS = [
    m for m in ("fork", "spawn") if m in multiprocessing.get_all_start_methods()
]


@pytest.fixture(params=START_METHODS, autouse=True)
def start_method(request, monkeypatch):
    monkeypatch.setattr(main, "MP_CONTEXT", multiprocessing.get_context(request.param))
    return request.param


def test_successful_handler_returns_result():
    result = main.execute_job(OkHandler, {"a": 1}, timeout=10, job_id="j")
    assert result == {"result": "ok", "echo": {"a": 1}}


def test_big_result_is_delivered():
    """Regression test for MR !3: results bigger than the pipe buffer."""
    start = time.monotonic()
    result = main.execute_job(BigResultHandler, {}, timeout=10, job_id="j")
    assert "error" not in result
    assert len(result["data"]) == BIG_RESULT_SIZE
    assert time.monotonic() - start < 5


def test_big_result_shortly_before_deadline_is_delivered():
    payload = {"size": 20 * 1024 * 1024, "sleep": 1.5}
    result = main.execute_job(BigResultHandler, payload, timeout=3, job_id="j")
    assert len(result.get("data", "")) == payload["size"]


def test_exception_leads_to_error_with_type_and_message():
    result = main.execute_job(RaisingHandler, {}, timeout=10, job_id="j")
    assert result == {
        "error": "Handler for path 'test/raise' raised RuntimeError: remote API said no"
    }


def test_hanging_handler_is_terminated_after_timeout():
    start = time.monotonic()
    result = main.execute_job(HangingHandler, {}, timeout=1, job_id="j")
    elapsed = time.monotonic() - start
    assert result == {"error": "Job exceeded the timeout of 1 s and was terminated"}
    assert 1 <= elapsed < 1 + main.KILL_GRACE_PERIOD


@pytest.fixture
def uvicorn_like_sigterm_handler():
    """uvicorn only sets a flag on SIGTERM; a forked child inherits this handler."""
    previous = signal.signal(signal.SIGTERM, lambda signum, frame: None)
    yield
    signal.signal(signal.SIGTERM, previous)


@pytest.mark.parametrize("blocking", [False, True])
def test_timed_out_handler_runs_its_cleanup_and_ends_quickly(
    tmp_path, uvicorn_like_sigterm_handler, blocking
):
    marker = tmp_path / "marker"
    start = time.monotonic()
    result = main.execute_job(
        CleanupHandler,
        {"marker": str(marker), "blocking": blocking},
        timeout=1,
        job_id="j",
    )
    elapsed = time.monotonic() - start
    assert result == {"error": "Job exceeded the timeout of 1 s and was terminated"}
    assert marker.read_text() == "cleaned up"
    assert elapsed < 1 + main.KILL_GRACE_PERIOD - 2  # not killed after the grace period


def test_dying_process_leads_to_error_without_waiting_for_timeout():
    start = time.monotonic()
    result = main.execute_job(DyingHandler, {}, timeout=30, job_id="j")
    assert result == {"error": "Handler process ended without result (exit code 3)"}
    assert time.monotonic() - start < 5


def test_non_dict_result_leads_to_error():
    result = main.execute_job(NonDictHandler, {}, timeout=10, job_id="j")
    assert result == {
        "error": "Handler for path 'test/non-dict' returned list instead of a dict"
    }


def test_none_result_leads_to_error():
    result = main.execute_job(NoneHandler, {}, timeout=10, job_id="j")
    assert result == {
        "error": "Handler for path 'test/none' returned NoneType instead of a dict"
    }


def test_not_serializable_result_leads_to_error():
    result = main.execute_job(NotSerializableHandler, {}, timeout=10, job_id="j")
    assert result["error"].startswith(
        "Result of handler for path 'test/not-serializable' is not JSON serializable"
    )
    assert "datetime" in result["error"]


def test_no_child_process_is_left_over():
    main.execute_job(HangingHandler, {}, timeout=1, job_id="j")
    main.execute_job(DyingHandler, {}, timeout=10, job_id="j")
    assert multiprocessing.active_children() == []


class _FakeResponse:
    status_code = 200


@pytest.mark.parametrize(
    "handler_cls, expected_key",
    [(OkHandler, "result"), (RaisingHandler, "error"), (HangingHandler, "error")],
)
def test_run_task_sends_exactly_one_callback(monkeypatch, handler_cls, expected_key):
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append({"url": url, "headers": headers, "json": json})
        return _FakeResponse()

    monkeypatch.setattr(main, "DEV_MODE", False)
    monkeypatch.setattr(main.requests, "post", fake_post)

    main.run_task(handler_cls, {}, "job-1", "tok", 1, "https://core/api/callback")

    assert len(calls) == 1
    assert calls[0]["url"] == "https://core/api/callback"
    assert calls[0]["headers"] == {"Perseus-Token": "tok"}
    assert calls[0]["json"]["job_id"] == "job-1"
    assert expected_key in calls[0]["json"]
