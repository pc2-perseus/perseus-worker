"""
PERSEUS worker template

Please check out the README.md to learn about adding handlers.
"""

from os import getenv
from multiprocessing import get_context
from multiprocessing.queues import Queue
import inspect
import json
import math
import requests
import logging
import asyncio
import queue
import signal
import time
import threading
from collections.abc import Iterable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, APIRouter, Request, Response, status, BackgroundTasks
from starlette.concurrency import run_in_threadpool

import handlers
import token_verification

logger = logging.getLogger("uvicorn.info")

DEV_MODE: bool = getenv("DEV_MODE", "False").lower() in [
    "true",
    "1",
]

# Seconds between checks whether the handler process is still alive
RESULT_POLL_INTERVAL: float = 0.5
# Seconds to wait after SIGTERM before a timed out handler process is killed
KILL_GRACE_PERIOD: float = 5

# Context used to create handler processes (replaceable in tests)
MP_CONTEXT = get_context()

WHITELIST_FILE = "whitelist.txt"
WHITELIST = token_verification.load_whitelist(WHITELIST_FILE)
KEY_RING = token_verification.CoreKeyRing(WHITELIST or [])
# returned by verify_job in DEV_MODE instead of a core URL
DEV_MODE_CORE_URL = "<DEV_MODE>"


def normalize_path(path: str) -> str:
    """Handler paths and request paths are compared without surrounding slashes."""
    return path.strip("/")


def build_handler_registry(
    classes: Iterable[type],
) -> tuple[dict[str, type[handlers.BaseHandler]], list[str]]:
    """
    Builds the mapping from path to handler class.

    Returns the registry and a list of problems. Handlers with a problem are
    not registered, so their path is answered with 404. If several handlers
    declare the same path, none of them is registered, because it would be
    undefined which one runs.
    """
    candidates: dict[str, list[type[handlers.BaseHandler]]] = {}
    problems: list[str] = []

    for cls in classes:
        if not issubclass(cls, handlers.BaseHandler) or cls is handlers.BaseHandler:
            continue
        name = f"{cls.__module__}.{cls.__qualname__}"
        path = getattr(cls, "path", None)
        if path is None:
            continue  # base classes for other handlers do not declare a path
        if not isinstance(path, str) or not normalize_path(path):
            problems.append(f"{name}: invalid path {path!r}")
            continue
        if inspect.isabstract(cls):
            problems.append(f"{name}: handle_request is not implemented")
            continue
        if not inspect.iscoroutinefunction(cls.handle_request):
            problems.append(f"{name}: handle_request has to be 'async'")
            continue
        candidates.setdefault(normalize_path(path), []).append(cls)

    registry: dict[str, type[handlers.BaseHandler]] = {}
    for path, found in candidates.items():
        if len(found) > 1:
            names = ", ".join(f"{c.__module__}.{c.__qualname__}" for c in found)
            problems.append(
                f"path '{path}' is declared by several handlers ({names}); "
                "none of them is registered"
            )
        else:
            registry[path] = found[0]

    return registry, problems


HANDLER_REGISTRY, HANDLER_PROBLEMS = build_handler_registry(handlers.HANDLER_CLASSES)


def log_handler_status():
    """Writes the result of the handler discovery to the log (at startup)."""
    for module_name, tb in handlers.FAILED_MODULES.items():
        logger.error(
            "Handler module %s could not be imported:\n%s", module_name, tb.rstrip()
        )
    for problem in HANDLER_PROBLEMS:
        logger.error("Handler not registered: %s", problem)

    if HANDLER_REGISTRY:
        logger.info(
            "Registered handlers: %s",
            ", ".join(
                f"/{path} ({cls.__name__})"
                for path, cls in sorted(HANDLER_REGISTRY.items())
            ),
        )
    else:
        logger.warning("No handlers registered")

    issues = len(handlers.FAILED_MODULES) + len(HANDLER_PROBLEMS)
    if issues:
        logger.error(
            "HANDLER SETUP INCOMPLETE: %i problem(s), see the errors above. "
            "Jobs for the affected handlers are rejected with 404.",
            issues,
        )


def verify_job(token: str, job_id: str) -> str | None:
    """
    Returns the URL of the whitelisted core instance that issued the job
    token, or None if the job must be rejected.
    """
    if DEV_MODE:
        return DEV_MODE_CORE_URL
    return KEY_RING.verify(token, job_id)


def error_result(message: str) -> dict[str, Any]:
    """Result that is sent to the callback if a job could not be executed."""
    return {"error": message}


def _raise_system_exit(signum: int, frame: Any):
    raise SystemExit(f"Handler process terminated by the worker (signal {signum})")


def install_child_signal_handlers():
    """
    A forked child inherits the signal handlers of uvicorn, which only set a
    flag on SIGTERM/SIGINT, so the child would keep running until SIGKILL.
    Raising SystemExit instead ends the handler at once and still runs its
    `finally` blocks and context managers (e.g. closing remote sessions,
    releasing locks) during the KILL_GRACE_PERIOD.
    """
    signal.signal(signal.SIGTERM, _raise_system_exit)
    signal.signal(signal.SIGINT, signal.default_int_handler)


def run_handler_in_process(
    handler_cls: type[handlers.BaseHandler], payload: dict[str, Any], q: Queue
):
    """
    Runs in the child process and puts exactly one message into the queue:
    ("ok", <result serialized as JSON string>) or ("error", <message>).

    The result is serialized here, so that only a string has to be passed
    through the queue. This avoids pickling problems with library objects
    and detects results that cannot be sent to the callback.
    """
    install_child_signal_handlers()
    path = handler_cls.path
    try:
        result = asyncio.run(handler_cls.handle_request(payload, DEV_MODE))
    except Exception as e:
        logger.exception("Handler for path %s raised an exception", path)
        q.put(("error", f"Handler for path '{path}' raised {type(e).__name__}: {e}"))
        return

    if not isinstance(result, dict):
        logger.error(
            "Handler for path %s returned %s instead of a dict",
            path,
            type(result).__name__,
        )
        q.put(
            (
                "error",
                f"Handler for path '{path}' returned {type(result).__name__} "
                "instead of a dict",
            )
        )
        return

    try:
        serialized = json.dumps(result)
    except (TypeError, ValueError) as e:
        logger.error("Result of handler for path %s is not JSON serializable", path)
        q.put(
            (
                "error",
                f"Result of handler for path '{path}' is not JSON serializable: {e}",
            )
        )
        return

    q.put(("ok", serialized))


def execute_job(
    handler_cls: type[handlers.BaseHandler],
    payload: dict[str, Any],
    timeout: float,
    job_id: str,
) -> dict[str, Any]:
    """
    Executes the handler in a separate process and returns its result or an
    error result. Never blocks (much) longer than `timeout`.

    The queue is read BEFORE the process is joined: a child process only
    terminates after all data it put into the queue has been read from the
    pipe (64 KiB buffer). Joining first leads to a deadlock for big results.
    """
    q = MP_CONTEXT.Queue()
    p = MP_CONTEXT.Process(
        target=run_handler_in_process, args=(handler_cls, payload, q)
    )
    deadline = time.monotonic() + timeout
    message = None
    p.start()
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # last chance for a result that arrived exactly at the deadline
                try:
                    message = q.get_nowait()
                except queue.Empty:
                    pass
                break
            try:
                # once a message starts to arrive, it is read completely,
                # even if that takes longer than the poll interval
                message = q.get(timeout=min(RESULT_POLL_INTERVAL, remaining))
                break
            except queue.Empty:
                if not p.is_alive():
                    # the child may have put its message right before exiting
                    try:
                        message = q.get(timeout=RESULT_POLL_INTERVAL)
                    except queue.Empty:
                        pass
                    break
    finally:
        if message is None and p.is_alive():
            p.terminate()
            p.join(KILL_GRACE_PERIOD)
            if p.is_alive():
                p.kill()
        p.join()
        q.close()
        q.join_thread()

    if message is None:
        if time.monotonic() < deadline:
            logger.error(
                "Handler process for job %s ended without result (exit code %s)",
                job_id,
                p.exitcode,
            )
            return error_result(
                f"Handler process ended without result (exit code {p.exitcode})"
            )
        logger.error("Timeout of %s s exceeded for job %s", timeout, job_id)
        return error_result(
            f"Job exceeded the timeout of {timeout} s and was terminated"
        )

    status_, value = message
    if status_ == "ok":
        return json.loads(value)
    return error_result(value)


def send_callback(result: dict[str, Any], job_id: str, token: str, callback_url: str):
    try:
        result["job_id"] = job_id
        if DEV_MODE:
            logger.info(
                "[DEV] Send callback to %s:\nToken: %s\nPayload: %s",
                callback_url,
                token,
                result,
            )
        else:
            callback = requests.post(
                callback_url,
                headers={"Perseus-Token": token},
                json=result,
                timeout=30,
            )
            if callback.status_code != 200:
                logger.error("Received status code %i", callback.status_code)
    except (requests.exceptions.RequestException, requests.exceptions.Timeout) as e:
        logger.error(e, exc_info=True)


def run_task(
    handler_cls: type[handlers.BaseHandler],
    payload: dict[str, Any],
    job_id: str,
    token: str,
    timeout: float,
    callback_url: str,
):
    try:
        result = execute_job(handler_cls, payload, timeout, job_id)
    except Exception as e:
        logger.error(e, exc_info=True)
        result = error_result(f"Worker failed to execute the job: {e}")

    send_callback(result, job_id, token, callback_url)


@asynccontextmanager
async def lifespan(app: FastAPI):
    log_handler_status()
    token_verification.log_setup(KEY_RING, WHITELIST, WHITELIST_FILE, DEV_MODE)
    if not DEV_MODE:
        # fetch the public keys in the background, so the startup is not delayed
        threading.Thread(
            target=KEY_RING.prefetch, name="public-key-prefetch", daemon=True
        ).start()
    yield


app = FastAPI(lifespan=lifespan)
router = APIRouter()


@router.post("/{full_path:path}")
async def process_post(
    full_path: str,
    request: Request,
    response: Response,
    background_tasks: BackgroundTasks,
):
    try:
        body = await request.json()
    except json.decoder.JSONDecodeError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "No valid JSON"

    try:
        if DEV_MODE:
            callback_url = "<EXAMPLE_CALLBACK_URL>"
        else:
            callback_url = body["callback_url"]
    except KeyError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Missing field 'callback_url'"

    try:
        payload = body["payload"]
    except KeyError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Missing field 'payload'"

    if type(payload) is not dict:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Field 'payload' has to be a dictionary"

    try:
        if DEV_MODE:
            job_id = "<EXAMPLE_JOB_ID>"
        else:
            job_id = body["job_id"]
    except KeyError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Missing field 'job_id'"

    try:
        if DEV_MODE:
            token = "<EXAMPLE_TOKEN>"
        else:
            token = body["token"]
    except KeyError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Missing field 'token'"

    try:
        timeout = body["timeout"]
    except KeyError:
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Missing field 'timeout'"

    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout)
        or timeout <= 0
    ):
        response.status_code = status.HTTP_400_BAD_REQUEST
        return "Field 'timeout' has to be a positive number"

    if DEV_MODE:
        logger.info(
            "[DEV] Received request with path %s and payload %s", full_path, payload
        )

    # runs in a thread, so a slow key fetch does not block the event loop
    core_url = await run_in_threadpool(verify_job, token, job_id)
    if core_url is None:
        response.status_code = status.HTTP_403_FORBIDDEN
        return "You are not allowed to submit jobs to this worker"

    # checked after the token, so that unauthenticated callers cannot find out
    # which handlers exist
    handler_cls = HANDLER_REGISTRY.get(normalize_path(full_path))
    if handler_cls is None:
        logger.warning("Rejected job %s for unknown path %s", job_id, full_path)
        response.status_code = status.HTTP_404_NOT_FOUND
        return f"No handler for path '{full_path}'"

    background_tasks.add_task(
        run_task,
        handler_cls,
        payload,
        job_id,
        token,
        timeout,
        callback_url,
    )

    return True


app.include_router(router)
