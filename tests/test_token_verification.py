import datetime
import logging
import threading
import time

import jwt
import pytest
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

import token_verification as tv

CORE_A = "https://core-a/api"
CORE_B = "https://core-b/api"
UNREACHABLE = "http://unreachable/api"


def new_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def pem(private_key) -> str:
    return (
        private_key.public_key()
        .public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
        .decode()
    )


def make_token(private_key, job_id="job-1", exp_in=600, nbf_in=0, **extra):
    now = datetime.datetime.now(tz=datetime.timezone.utc)
    claims = {
        "user": job_id,
        "exp": now + datetime.timedelta(seconds=exp_in),
        "nbf": now + datetime.timedelta(seconds=nbf_in),
        **extra,
    }
    return jwt.encode(claims, private_key, algorithm="RS256")


class FakeResponse:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body

    def raise_for_status(self):
        if self.status_code != 200:
            raise requests.HTTPError(f"{self.status_code} Error")

    def json(self):
        return self._body


class FakeCores:
    """Simulates the /public-key endpoints of several core instances."""

    def __init__(self):
        self.keys: dict[str, object] = {}
        self.calls: list[str] = []
        self.delay: dict[str, float] = {}
        self.lock = threading.Lock()

    def get(self, url, timeout):
        base = url.removesuffix("/public-key")
        with self.lock:
            self.calls.append(base)
        if base == UNREACHABLE:
            time.sleep(self.delay.get(base, 0))
            raise requests.ConnectTimeout(f"timed out after {timeout} s")
        time.sleep(self.delay.get(base, 0))
        if base not in self.keys:
            return FakeResponse(404, {"detail": "not found"})
        return FakeResponse(200, {"public_key": pem(self.keys[base])})

    def count(self, base):
        return self.calls.count(base)


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def cores(monkeypatch):
    fake = FakeCores()
    monkeypatch.setattr(tv.requests, "get", fake.get)
    return fake


@pytest.fixture
def clock():
    return FakeClock()


def ring(urls, clock, **kwargs):
    defaults = dict(
        ttl=3600, refresh_interval=60, retry_interval=60, fetch_timeout=10, leeway=30
    )
    defaults.update(kwargs)
    return tv.CoreKeyRing(urls, clock=clock, **defaults)


# ---------- verification ----------


def test_valid_token_is_accepted_and_key_is_cached(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    r = ring([CORE_A], clock)
    assert r.verify(make_token(key), "job-1") == CORE_A
    assert r.verify(make_token(key, "job-2"), "job-2") == CORE_A
    assert cores.count(CORE_A) == 1  # second job verified locally


def test_returns_the_instance_that_issued_the_token(cores, clock):
    key_a, key_b = new_key(), new_key()
    cores.keys.update({CORE_A: key_a, CORE_B: key_b})
    r = ring([CORE_A, CORE_B], clock)
    assert r.verify(make_token(key_b), "job-1") == CORE_B
    assert r.verify(make_token(key_a), "job-1") == CORE_A


def test_unreachable_instance_does_not_delay_other_instances(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    cores.delay[UNREACHABLE] = 3  # slower than the core's request timeout would allow
    r = ring([UNREACHABLE, CORE_A], clock)

    start = time.monotonic()
    assert r.verify(make_token(key), "job-1") == CORE_A
    assert time.monotonic() - start < 1.5

    # further jobs: verified locally, the unreachable instance is not contacted
    calls_before = cores.count(UNREACHABLE)
    start = time.monotonic()
    assert r.verify(make_token(key, "job-2"), "job-2") == CORE_A
    assert time.monotonic() - start < 0.5
    assert cores.count(UNREACHABLE) == calls_before


def test_unreachable_instance_is_retried_only_after_retry_interval(cores, clock):
    r = ring([UNREACHABLE], clock)
    token = make_token(new_key())
    assert r.verify(token, "job-1") is None
    assert r.verify(token, "job-1") is None
    assert cores.count(UNREACHABLE) == 1
    clock.now += 61
    assert r.verify(token, "job-1") is None
    assert cores.count(UNREACHABLE) == 2


def test_rotated_key_is_fetched_again(cores, clock):
    old, new = new_key(), new_key()
    cores.keys[CORE_A] = old
    r = ring([CORE_A], clock)
    r.prefetch()
    cores.keys[CORE_A] = new  # core restarted with a new key
    clock.now += 61
    assert r.verify(make_token(new), "job-1") == CORE_A
    assert cores.count(CORE_A) == 2


def test_forged_tokens_trigger_at_most_one_refresh_per_interval(cores, clock):
    cores.keys[CORE_A] = new_key()
    r = ring([CORE_A], clock)
    r.prefetch()
    clock.now += 61
    attacker = new_key()
    for i in range(20):
        assert r.verify(make_token(attacker), "job-1") is None
        clock.now += 1
    assert cores.count(CORE_A) == 2  # prefetch + one refresh


def test_key_is_fetched_again_after_ttl(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    r = ring([CORE_A], clock, ttl=100)
    assert r.verify(make_token(key), "job-1") == CORE_A
    clock.now += 99
    assert r.verify(make_token(key), "job-1") == CORE_A
    assert cores.count(CORE_A) == 1
    clock.now += 2
    assert r.verify(make_token(key), "job-1") == CORE_A
    assert cores.count(CORE_A) == 2


def test_concurrent_verifications_fetch_the_key_only_once(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    cores.delay[CORE_A] = 0.5
    r = ring([CORE_A], clock)
    results = []
    threads = [
        threading.Thread(
            target=lambda: results.append(r.verify(make_token(key), "job-1"))
        )
        for _ in range(5)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert results == [CORE_A] * 5
    assert cores.count(CORE_A) == 1


def test_no_whitelisted_instance_rejects_everything(cores, clock, caplog):
    with caplog.at_level(logging.WARNING, logger=tv.logger.name):
        assert ring([], clock).verify(make_token(new_key()), "job-1") is None
    assert "no PERSEUS core instance is whitelisted" in caplog.text
    assert cores.calls == []


# ---------- rejected tokens: one warning line, no traceback ----------


def assert_single_warning(caplog, text):
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1, [r.getMessage() for r in warnings]
    assert text in warnings[0].getMessage()
    assert warnings[0].exc_info is None


@pytest.mark.parametrize(
    "token_kwargs, job_id, text",
    [
        (dict(exp_in=-120), "job-1", "Rejected expired token for job job-1"),
        (dict(nbf_in=120), "job-1", "not valid yet"),
        (dict(), "job-other", "the token belongs to another job"),
    ],
)
def test_rejected_tokens_are_logged_once_without_traceback(
    cores, clock, caplog, token_kwargs, job_id, text
):
    key = new_key()
    cores.keys.update({CORE_A: key, CORE_B: new_key()})
    r = ring([CORE_B, CORE_A], clock)
    r.prefetch()
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=tv.logger.name):
        assert r.verify(make_token(key, **token_kwargs), job_id) is None
    assert_single_warning(caplog, text)


def test_malformed_token_is_rejected_without_fetching(cores, clock, caplog):
    cores.keys[CORE_A] = new_key()
    r = ring([CORE_A], clock)
    with caplog.at_level(logging.INFO, logger=tv.logger.name):
        assert r.verify("not-a-jwt", "job-1") is None
    assert_single_warning(caplog, "Rejected malformed token for job job-1")
    assert cores.calls == []


def test_small_clock_difference_is_tolerated(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    r = ring([CORE_A], clock, leeway=30)
    assert r.verify(make_token(key, nbf_in=10), "job-1") == CORE_A
    assert r.verify(make_token(key, exp_in=-10), "job-1") == CORE_A


def test_missing_user_claim_is_rejected(cores, clock):
    key = new_key()
    cores.keys[CORE_A] = key
    token = jwt.encode({"exp": int(time.time()) + 60}, key, algorithm="RS256")
    assert ring([CORE_A], clock).verify(token, "job-1") is None


def test_invalid_public_key_response_is_handled(cores, clock, monkeypatch, caplog):
    monkeypatch.setattr(
        tv.requests, "get", lambda url, timeout: FakeResponse(200, {"public_key": "x"})
    )
    with caplog.at_level(logging.ERROR, logger=tv.logger.name):
        assert ring([CORE_A], clock).verify(make_token(new_key()), "job-1") is None
    assert (
        "Cannot fetch public key of PERSEUS core instance https://core-a/api"
        in caplog.text
    )


# ---------- whitelist and settings ----------


def test_load_whitelist(tmp_path):
    f = tmp_path / "whitelist.txt"
    f.write_text(
        "# production\nhttps://core-a/api/\n\n  https://core-b/api  \n"
        "https://core-a/api\n# test instance\n"
    )
    assert tv.load_whitelist(str(f)) == [CORE_A, CORE_B]


def test_missing_whitelist_returns_none(tmp_path):
    assert tv.load_whitelist(str(tmp_path / "missing.txt")) is None


@pytest.mark.parametrize(
    "raw, allow_zero, expected, problem",
    [
        (None, True, 5.0, False),
        ("", True, 5.0, False),
        ("12.5", True, 12.5, False),
        ("0", True, 0.0, False),
        ("0", False, 5.0, True),
        ("-1", True, 5.0, True),
        ("abc", True, 5.0, True),
        ("inf", True, 5.0, True),
    ],
)
def test_float_setting(monkeypatch, raw, allow_zero, expected, problem):
    if raw is None:
        monkeypatch.delenv("TEST_SETTING", raising=False)
    else:
        monkeypatch.setenv("TEST_SETTING", raw)
    problems = []
    assert tv.float_setting("TEST_SETTING", 5, allow_zero, problems) == expected
    assert bool(problems) == problem


@pytest.mark.parametrize(
    "whitelist, dev_mode, text, level",
    [
        (None, False, "not found", logging.ERROR),
        ([], False, "is empty", logging.ERROR),
        (
            [CORE_A],
            False,
            "Whitelisted PERSEUS core instances: https://core-a/api",
            logging.INFO,
        ),
        (None, True, "DEV_MODE is active", logging.WARNING),
    ],
)
def test_log_setup(caplog, clock, whitelist, dev_mode, text, level):
    r = ring(whitelist or [], clock)
    with caplog.at_level(logging.INFO, logger=tv.logger.name):
        tv.log_setup(r, whitelist, "whitelist.txt", dev_mode)
    record = next(rec for rec in caplog.records if text in rec.getMessage())
    assert record.levelno == level
