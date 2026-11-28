import hashlib
import hmac
import logging
import os
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

from .db import database_url
from .events import json_bytes

BACKOFF_SECONDS = (2, 5, 15)
LOGGER = logging.getLogger("relaywatch.worker")


@dataclass(frozen=True)
class Outcome:
    status_code: int | None
    duration_ms: int
    error: str | None = None

    @property
    def successful(self) -> bool:
        return self.status_code is not None and 200 <= self.status_code < 300

    @property
    def retryable(self) -> bool:
        return self.status_code is None or self.status_code in (408, 429) or self.status_code >= 500


def sign(secret: bytes, body: bytes) -> str:
    return "sha256=" + hmac.new(secret, body, hashlib.sha256).hexdigest()


def deliver(
    client: httpx.Client, event: dict[str, Any], number: int, secret: bytes
) -> Outcome:
    body = json_bytes(
        {
            "id": str(event["id"]),
            "topic": event["topic"],
            "payload": event["payload"],
            "created_at": event["created_at"].isoformat(),
        }
    )
    started = time.monotonic()
    try:
        # Only the status is needed. Do not buffer an unbounded response body.
        with client.stream(
            "POST",
            f"/receive/{event['scenario']}",
            content=body,
            headers={
                "Content-Type": "application/json",
                "X-Event-ID": str(event["id"]),
                "X-Delivery-Attempt": str(number),
                "X-Relay-Signature": sign(secret, body),
            },
        ) as response:
            return Outcome(response.status_code, round((time.monotonic() - started) * 1000))
    except httpx.TransportError as exc:
        return Outcome(None, round((time.monotonic() - started) * 1000), type(exc).__name__)


def process_next(
    conn: psycopg.Connection,
    client: httpx.Client,
    secret: bytes,
    backoff: Sequence[int] = BACKOFF_SECONDS,
) -> bool:
    with conn.transaction():
        # Bound the transaction with the HTTP timeout. A crashed worker releases its row lock.
        event = conn.execute(
            """
            SELECT id, topic, payload, scenario, attempt_count, created_at
            FROM events WHERE status = 'pending' AND next_attempt_at <= now()
            ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            """
        ).fetchone()
        if event is None:
            return False

        number = event["attempt_count"] + 1
        started_at: datetime = conn.execute("SELECT clock_timestamp() AS ts").fetchone()["ts"]
        outcome = deliver(client, event, number, secret)
        finished_at = started_at + timedelta(milliseconds=outcome.duration_ms)
        next_attempt_at = finished_at
        if outcome.successful:
            status = "delivered"
        elif outcome.retryable and number <= len(backoff):
            status = "pending"
            next_attempt_at += timedelta(seconds=backoff[number - 1])
        else:
            status = "failed"

        conn.execute(
            """
            INSERT INTO attempts (event_id, number, started_at, status_code, duration_ms, error)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (event["id"], number, started_at, outcome.status_code, outcome.duration_ms, outcome.error),
        )
        conn.execute(
            "UPDATE events SET status = %s, attempt_count = %s, next_attempt_at = %s WHERE id = %s",
            (status, number, next_attempt_at, event["id"]),
        )
    LOGGER.info("event=%s attempt=%s status=%s http=%s", event["id"], number, status, outcome.status_code)
    return True


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    secret = os.environ["RELAY_SIGNING_SECRET"].encode()
    with (
        httpx.Client(base_url=os.environ["RECEIVER_URL"], timeout=2.0) as client,
        psycopg.connect(database_url(), row_factory=dict_row, autocommit=True) as conn,
    ):
        while True:
            if not process_next(conn, client, secret):
                time.sleep(0.5)


if __name__ == "__main__":
    main()
