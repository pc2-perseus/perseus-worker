"""
Verification of job tokens issued by whitelisted PERSEUS core instances.

The public keys of the whitelisted instances are cached, so that a token can
usually be verified locally without any network request. A key is fetched
again when it is older than PUBLIC_KEY_CACHE_TTL or when a token does not
match it (key rotation), but at most once per PUBLIC_KEY_REFRESH_INTERVAL per
instance. An instance that could not be reached is skipped for
PUBLIC_KEY_RETRY_INTERVAL. Keys are fetched in parallel, so an unreachable
instance does not delay tokens issued by another instance.
"""

import logging
import math
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from os import getenv
from typing import Any

import jwt
import requests
from cryptography.hazmat.primitives.serialization import load_pem_public_key

logger = logging.getLogger("uvicorn.info")

# Problems with settings from environment variables, logged at startup
SETTING_PROBLEMS: list[str] = []


def float_setting(
    name: str,
    default: float,
    allow_zero: bool = True,
    problems: list[str] | None = None,
) -> float:
    """
    Reads a non-negative number from an environment variable. Invalid values
    are reported in `problems` and replaced by the default.
    """
    problems = SETTING_PROBLEMS if problems is None else problems
    raw = getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError:
        value = math.nan
    if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
        problems.append(f"{name}={raw!r} is invalid, using the default {default:g}")
        return default
    return value


# Seconds a fetched public key is used before it is fetched again
PUBLIC_KEY_CACHE_TTL = float_setting("PUBLIC_KEY_CACHE_TTL", 3600, allow_zero=False)
# Minimum seconds between two fetches of the same key after a token did not match
PUBLIC_KEY_REFRESH_INTERVAL = float_setting("PUBLIC_KEY_REFRESH_INTERVAL", 60)
# Seconds an instance is skipped after its key could not be fetched
PUBLIC_KEY_RETRY_INTERVAL = float_setting("PUBLIC_KEY_RETRY_INTERVAL", 60)
# Timeout in seconds for fetching a public key
PUBLIC_KEY_FETCH_TIMEOUT = float_setting(
    "PUBLIC_KEY_FETCH_TIMEOUT", 10, allow_zero=False
)
# Seconds of tolerated clock difference between core and worker (exp/nbf)
TOKEN_LEEWAY = float_setting("TOKEN_LEEWAY", 30)


def load_whitelist(file_path: str) -> list[str] | None:
    """
    Reads the URLs of the whitelisted core instances (one per line). Empty
    lines and lines starting with '#' are ignored, trailing slashes removed.
    Returns None if the file does not exist.
    """
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            lines = [line.strip() for line in f]
    except FileNotFoundError:
        return None
    urls: list[str] = []
    for line in lines:
        if not line or line.startswith("#"):
            continue
        url = line.rstrip("/")
        if url not in urls:
            urls.append(url)
    return urls


@dataclass
class _Instance:
    url: str
    key: Any = None
    fetched_at: float | None = None
    last_attempt: float | None = None
    last_failure: float | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)


# marker: the token was not signed with this key, try the next instance
_WRONG_KEY = object()


class CoreKeyRing:
    def __init__(
        self,
        urls: Iterable[str],
        *,
        ttl: float = PUBLIC_KEY_CACHE_TTL,
        refresh_interval: float = PUBLIC_KEY_REFRESH_INTERVAL,
        retry_interval: float = PUBLIC_KEY_RETRY_INTERVAL,
        fetch_timeout: float = PUBLIC_KEY_FETCH_TIMEOUT,
        leeway: float = TOKEN_LEEWAY,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.instances = [_Instance(url) for url in urls]
        self.ttl = ttl
        self.refresh_interval = refresh_interval
        self.retry_interval = retry_interval
        self.fetch_timeout = fetch_timeout
        self.leeway = leeway
        self.clock = clock

    @property
    def urls(self) -> list[str]:
        return [inst.url for inst in self.instances]

    # ---------- public API ----------

    def verify(self, token: str, job_id: str) -> str | None:
        """
        Returns the URL of the whitelisted core instance that issued the token
        for this job, or None if the token is rejected.
        """
        if not self.instances:
            logger.warning(
                "Rejected job %s: no PERSEUS core instance is whitelisted", job_id
            )
            return None
        try:
            jwt.get_unverified_header(token)
        except jwt.InvalidTokenError as e:
            logger.warning("Rejected malformed token for job %s: %s", job_id, e)
            return None

        now = self.clock()

        # 1) local verification with cached keys (normal case, no network)
        for inst in self.instances:
            if self._is_fresh(inst, now):
                outcome = self._check(inst, inst.key, token, job_id)
                if outcome is not _WRONG_KEY:
                    return outcome

        # 2) fetch missing, outdated or possibly rotated keys in parallel
        candidates = [inst for inst in self.instances if self._may_fetch(inst, now)]
        if candidates:
            executor = ThreadPoolExecutor(
                max_workers=len(candidates), thread_name_prefix="public-key"
            )
            try:
                futures = {
                    executor.submit(self._fetch, inst): inst for inst in candidates
                }
                for future in as_completed(futures):
                    key = future.result()
                    if key is None:
                        continue
                    outcome = self._check(futures[future], key, token, job_id)
                    if outcome is not _WRONG_KEY:
                        return outcome
            finally:
                # do not wait for slow instances once the token is verified
                executor.shutdown(wait=False)

        logger.warning(
            "Rejected token for job %s: not signed by any reachable whitelisted "
            "PERSEUS core instance",
            job_id,
        )
        return None

    def prefetch(self):
        """Fetches the keys of all instances in parallel (used at startup)."""
        if not self.instances:
            return
        with ThreadPoolExecutor(max_workers=len(self.instances)) as executor:
            list(executor.map(self._fetch, self.instances))

    # ---------- internals ----------

    def _is_fresh(self, inst: _Instance, now: float) -> bool:
        return (
            inst.key is not None
            and inst.fetched_at is not None
            and now - inst.fetched_at < self.ttl
        )

    def _may_fetch(self, inst: _Instance, now: float) -> bool:
        if (
            inst.last_failure is not None
            and now - inst.last_failure < self.retry_interval
        ):
            return False
        if not self._is_fresh(inst, now):
            return True
        # the cached key did not match: maybe the key was rotated
        return (
            inst.last_attempt is None
            or now - inst.last_attempt >= self.refresh_interval
        )

    def _fetch(self, inst: _Instance) -> Any:
        requested_at = self.clock()
        with inst.lock:
            if inst.last_attempt is not None and inst.last_attempt >= requested_at:
                # another thread fetched the key while we were waiting
                return inst.key if inst.last_failure is None else None
            now = self.clock()
            inst.last_attempt = now
            try:
                response = requests.get(
                    inst.url + "/public-key", timeout=self.fetch_timeout
                )
                response.raise_for_status()
                key = load_pem_public_key(response.json()["public_key"].encode())
            except Exception as e:
                inst.last_failure = now
                logger.error(
                    "Cannot fetch public key of PERSEUS core instance %s "
                    "(next attempt in %g s at the earliest): %s: %s",
                    inst.url,
                    self.retry_interval,
                    type(e).__name__,
                    e,
                )
                return None
            inst.key = key
            inst.fetched_at = now
            inst.last_failure = None
            logger.info("Fetched public key of PERSEUS core instance %s", inst.url)
            return key

    def _check(self, inst: _Instance, key: Any, token: str, job_id: str) -> Any:
        try:
            claims = jwt.decode(token, key, algorithms=["RS256"], leeway=self.leeway)
        except jwt.InvalidSignatureError:
            return _WRONG_KEY
        except jwt.ExpiredSignatureError:
            logger.warning(
                "Rejected expired token for job %s (issued by %s)", job_id, inst.url
            )
            return None
        except jwt.ImmatureSignatureError:
            logger.warning(
                "Rejected token for job %s (issued by %s): not valid yet, "
                "check the clocks of core and worker",
                job_id,
                inst.url,
            )
            return None
        except jwt.InvalidTokenError as e:
            logger.warning(
                "Rejected invalid token for job %s (issued by %s): %s",
                job_id,
                inst.url,
                e,
            )
            return None
        if claims.get("user") != job_id:
            logger.warning(
                "Rejected token for job %s (issued by %s): the token belongs to another job",
                job_id,
                inst.url,
            )
            return None
        return inst.url


def log_setup(
    key_ring: CoreKeyRing,
    whitelist: list[str] | None,
    whitelist_file: str,
    dev_mode: bool,
):
    """Writes the token verification setup to the log (at startup)."""
    for problem in SETTING_PROBLEMS:
        logger.error("Invalid setting: %s", problem)
    if dev_mode:
        logger.warning("DEV_MODE is active: job tokens are NOT verified")
        return
    if whitelist is None:
        logger.error(
            "Whitelist file %s not found: no PERSEUS core instance is whitelisted, "
            "all jobs will be rejected",
            whitelist_file,
        )
    elif not whitelist:
        logger.error(
            "Whitelist file %s is empty: all jobs will be rejected", whitelist_file
        )
    else:
        logger.info("Whitelisted PERSEUS core instances: %s", ", ".join(key_ring.urls))
