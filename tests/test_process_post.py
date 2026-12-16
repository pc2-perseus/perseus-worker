import pytest
from fastapi.testclient import TestClient

import main


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(main, "DEV_MODE", True)
    return TestClient(main.app)


@pytest.mark.parametrize("timeout", ["10", None, True, 0, -5, [], {}])
def test_invalid_timeout_is_rejected(client, timeout):
    response = client.post("/echo", json={"payload": {}, "timeout": timeout})
    assert response.status_code == 400
    assert response.json() == "Field 'timeout' has to be a positive number"


def test_non_finite_timeout_is_rejected(client):
    response = client.post(
        "/echo",
        content='{"payload": {}, "timeout": NaN}',
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 400


@pytest.mark.parametrize("timeout", [5, 2.5])
def test_valid_timeout_is_accepted(client, timeout):
    response = client.post("/echo", json={"payload": {"a": 1}, "timeout": timeout})
    assert response.status_code == 200
    assert response.json() is True


@pytest.fixture
def recorded_tasks(monkeypatch):
    calls = []
    monkeypatch.setattr(main, "run_task", lambda *args: calls.append(args))
    return calls


def test_unknown_path_is_rejected_without_background_task(client, recorded_tasks):
    response = client.post("/does-not-exist", json={"payload": {}, "timeout": 5})
    assert response.status_code == 404
    assert response.json() == "No handler for path 'does-not-exist'"
    assert recorded_tasks == []


@pytest.mark.parametrize("path", ["/echo", "/echo/"])
def test_known_path_starts_background_task(client, recorded_tasks, path):
    response = client.post(path, json={"payload": {"a": 1}, "timeout": 5})
    assert response.status_code == 200
    assert len(recorded_tasks) == 1
    assert recorded_tasks[0][0] is main.HANDLER_REGISTRY["echo"]


PRODUCTION_BODY = {
    "payload": {},
    "timeout": 5,
    "callback_url": "https://core/api/callback",
    "job_id": "job-1",
    "token": "tok",
}


@pytest.mark.parametrize("token_valid, expected_status", [(False, 403), (True, 404)])
def test_unknown_path_is_only_revealed_after_token_check(
    monkeypatch, recorded_tasks, token_valid, expected_status
):
    monkeypatch.setattr(main, "DEV_MODE", False)
    monkeypatch.setattr(
        main,
        "verify_job",
        lambda token, job_id: "https://core" if token_valid else None,
    )
    response = TestClient(main.app).post("/does-not-exist", json=PRODUCTION_BODY)
    assert response.status_code == expected_status
    assert recorded_tasks == []


def test_token_verification_does_not_block_the_event_loop(monkeypatch, recorded_tasks):
    import asyncio
    import time

    import httpx

    def slow_verify(token, job_id):
        time.sleep(1)  # e.g. a slow public key fetch
        return "https://core"

    monkeypatch.setattr(main, "DEV_MODE", False)
    monkeypatch.setattr(main, "verify_job", slow_verify)

    async def two_requests():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://w") as c:
            return await asyncio.gather(
                c.post("/echo", json=PRODUCTION_BODY),
                c.post("/echo", json=PRODUCTION_BODY),
            )

    start = time.monotonic()
    responses = asyncio.run(two_requests())
    assert [r.status_code for r in responses] == [200, 200]
    assert time.monotonic() - start < 1.8  # sequential would take >= 2 s
