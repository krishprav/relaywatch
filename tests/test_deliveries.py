import os
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.rows import dict_row

from relaywatch.api import app
from relaywatch.db import database_url
from relaywatch.events import json_bytes
from relaywatch.receiver import app as receiver_app
from relaywatch.worker import process_next, sign

SECRET = b"test-signer"
PAYLOAD = {"topic": "invoice.paid", "payload": {"amount_minor": 2500}}


@pytest.fixture(autouse=True)
def fresh_tables():
    assert os.environ.get("RELAYWATCH_TEST_DATABASE") == "1", "Use a disposable database"
    with connect() as conn:
        conn.execute("TRUNCATE attempts, events, receipts")


@pytest.fixture
def api():
    with TestClient(app) as client:
        yield client


def connect():
    return psycopg.connect(database_url(), autocommit=True, row_factory=dict_row)


def enqueue(api, body=PAYLOAD, key=None):
    return api.post("/api/events", json=body, headers={"Idempotency-Key": key or str(uuid4())})


def test_concurrent_ingest_is_idempotent(api):
    with ThreadPoolExecutor(max_workers=6) as executor:
        responses = list(executor.map(lambda _: enqueue(api, key="invoice-42"), range(6)))

    assert sorted(response.status_code for response in responses) == [200] * 5 + [201]
    ids = {response.json()["id"] for response in responses}
    assert len(ids) == 1
    event_id = ids.pop()
    assert responses[0].headers["Location"] == f"/api/events/{event_id}"
    assert len(api.get("/api/events?status=pending").json()) == 1
    assert enqueue(api, {**PAYLOAD, "scenario": "transient"}, key="invoice-42").status_code == 409
    assert enqueue(api, key="invoice-42").json()["id"] == event_id


def test_payload_validation(api):
    assert api.post("/api/events", json=PAYLOAD).status_code == 422
    assert enqueue(api, {**PAYLOAD, "topic": "Invoice?"}).status_code == 422
    assert enqueue(api, {**PAYLOAD, "payload": {"message": "a" * 17_000}}).status_code == 413
    assert enqueue(api, {**PAYLOAD, "payload": {"message": "\0"}}).status_code == 422
    assert api.get(f"/api/events/{uuid4()}").status_code == 404


def test_jsonb_numeric_normalization_preserves_idempotency(api):
    body = {**PAYLOAD, "payload": {"value": 1e20}}
    assert enqueue(api, body, key="normalized").status_code == 201
    assert enqueue(api, body, key="normalized").status_code == 200


def test_retry_timeline(api):
    event_id = enqueue(api).json()["id"]
    results = iter((503, 429, 200))

    def receiver(request):
        assert request.headers["X-Relay-Signature"] == sign(SECRET, request.content)
        assert request.headers["X-Event-ID"] == event_id
        return httpx.Response(next(results))

    with (
        connect() as conn,
        httpx.Client(base_url="http://receiver", transport=httpx.MockTransport(receiver)) as client,
    ):
        for _ in range(2):
            assert process_next(conn, client, SECRET)
            assert api.get(f"/api/events/{event_id}").json()["status"] == "pending"
            assert not process_next(conn, client, SECRET)
            conn.execute("UPDATE events SET next_attempt_at = now() WHERE id = %s", (event_id,))
        assert process_next(conn, client, SECRET)
        assert not process_next(conn, client, SECRET)

    event = api.get(f"/api/events/{event_id}").json()
    assert event["status"] == "delivered"
    assert [(row["number"], row["status_code"]) for row in event["attempts"]] == [
        (1, 503), (2, 429), (3, 200)
    ]


@pytest.mark.parametrize("response_code, expected_count", [(422, 1), (503, 4)])
def test_failure_is_terminal_at_the_right_attempt(api, response_code, expected_count):
    event_id = enqueue(api).json()["id"]
    with (
        connect() as conn,
        httpx.Client(
            base_url="http://receiver",
            transport=httpx.MockTransport(lambda _: httpx.Response(response_code)),
        ) as client,
    ):
        for _ in range(expected_count):
            assert process_next(conn, client, SECRET)
            conn.execute("UPDATE events SET next_attempt_at = now() WHERE id = %s", (event_id,))
        assert not process_next(conn, client, SECRET)
    event = api.get(f"/api/events/{event_id}").json()
    assert event["status"] == "failed"
    assert event["attempt_count"] == expected_count


def test_transport_timeout_is_recorded(api):
    event_id = enqueue(api).json()["id"]

    def timeout(request):
        raise httpx.ReadTimeout("demo", request=request)

    with (
        connect() as conn,
        httpx.Client(base_url="http://receiver", transport=httpx.MockTransport(timeout)) as client,
    ):
        assert process_next(conn, client, SECRET)
    event = api.get(f"/api/events/{event_id}").json()
    assert event["status"] == "pending"
    assert event["attempts"][0]["error"] == "ReadTimeout"
    assert event["attempts"][0]["status_code"] is None


def test_worker_skips_locked_event(api):
    locked_id, other_id = [enqueue(api).json()["id"] for _ in range(2)]
    seen = []

    def receiver(request):
        seen.append(request.headers["X-Event-ID"])
        return httpx.Response(200)

    with (
        connect() as holder,
        holder.transaction(),
        connect() as conn,
        httpx.Client(base_url="http://receiver", transport=httpx.MockTransport(receiver)) as client,
    ):
        holder.execute("SELECT id FROM events WHERE id = %s FOR UPDATE", (locked_id,))
        assert process_next(conn, client, SECRET)
        assert not process_next(conn, client, SECRET)
    assert seen == [other_id]


def test_metrics_count_events_and_attempts_in_the_requested_window(api):
    recent, old, pending = [enqueue(api).json()["id"] for _ in range(3)]
    with connect() as conn:
        conn.execute("UPDATE events SET created_at = now() - interval '3 hours' WHERE id = %s", (old,))
        conn.execute("UPDATE events SET status = 'delivered' WHERE id = %s", (recent,))
        conn.execute(
            """
            INSERT INTO attempts (event_id, number, duration_ms, status_code)
            VALUES (%s, 1, 42, 503), (%s, 2, 40, 200)
            """,
            (recent, recent),
        )

    assert api.get(f"/api/events/{pending}").json()["attempts"] == []
    assert api.get("/api/metrics?hours=1").json() == [
        {"status": "delivered", "event_count": 1, "attempt_count": 2, "failed_attempt_count": 1},
        {"status": "pending", "event_count": 1, "attempt_count": 0, "failed_attempt_count": 0},
    ]
    assert api.get("/api/metrics?hours=24").json()[1]["event_count"] == 2


def test_receiver_verifies_signature_and_deduplicates(monkeypatch):
    monkeypatch.setenv("RELAY_SIGNING_SECRET", SECRET.decode())
    event_id = str(uuid4())
    body = json_bytes({"id": event_id, "topic": "invoice.paid"})
    headers = {"X-Event-ID": event_id, "X-Delivery-Attempt": "1"}

    with TestClient(receiver_app) as client:
        assert client.post("/receive/ok", content=body, headers=headers).status_code == 401
        headers["X-Relay-Signature"] = sign(SECRET, body)
        assert client.post("/receive/ok", content=body + b" ", headers=headers).status_code == 401
        assert client.post("/receive/ok", content=body, headers=headers).json()["duplicate"] is False
        assert client.post("/receive/ok", content=body, headers=headers).json()["duplicate"] is True

    with connect() as conn:
        assert conn.execute("SELECT count(*) AS total FROM receipts").fetchone()["total"] == 1
