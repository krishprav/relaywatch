import os
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.staticfiles import StaticFiles
from psycopg.errors import DataError
from psycopg.types.json import Jsonb

from .db import lifespan
from .demo import (
    PUBLIC_DEMO,
    SAMPLE_PAYLOAD,
    SAMPLE_TOPIC,
    demo_lifespan,
    demo_requests,
    limit_demo_events,
    session_id,
)
from .events import EventRequest, json_bytes
from .receiver import receive

EVENT_FIELDS = """
id, topic, payload, scenario, status, attempt_count, next_attempt_at, created_at
"""


app = FastAPI(
    title="RelayWatch", version="0.1.0", lifespan=demo_lifespan if PUBLIC_DEMO else lifespan
)
if PUBLIC_DEMO:
    app.middleware("http")(demo_requests)
    app.add_api_route("/receive/{scenario}", receive, methods=["POST"], include_in_schema=False)


@app.get("/healthz", include_in_schema=False)
def liveness():
    return {"status": "ok"}


@app.get("/api/config", include_in_schema=False)
def dashboard_config():
    return {"public_demo": PUBLIC_DEMO}


@app.get("/api/health")
def health(request: Request):
    with request.app.state.pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"status": "ok"}


@app.post("/api/events", status_code=201)
def enqueue(
    event: EventRequest,
    request: Request,
    response: Response,
    key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=128)],
):
    session = session_id(request)
    if session is not None:
        if event.topic != SAMPLE_TOPIC or event.payload != SAMPLE_PAYLOAD:
            raise HTTPException(422, "The public demo accepts only the sample invoice payload")
        key = f"{session}:{key}"
    try:
        canonical_payload = json_bytes(event.payload)
    except (UnicodeError, ValueError) as exc:
        raise HTTPException(422, "Payload must contain valid UTF-8 JSON") from exc
    if len(canonical_payload) > 16_384:
        raise HTTPException(413, "Payload exceeds 16 KiB")
    try:
        with request.app.state.pool.connection() as conn:
            if session is not None:
                conn.execute("SELECT pg_advisory_xact_lock(724065921)")
            row = conn.execute(
                f"""
                INSERT INTO events (id, idempotency_key, topic, payload, scenario)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING {EVENT_FIELDS}
                """,
                (uuid4(), key, event.topic, Jsonb(event.payload), event.scenario.value),
            ).fetchone()
            if row is None:
                row = conn.execute(
                    f"""
                    SELECT {EVENT_FIELDS},
                           (topic, scenario, payload) = (%s, %s, %s) AS same_request
                    FROM events WHERE idempotency_key = %s
                    """,
                    (event.topic, event.scenario.value, Jsonb(event.payload), key),
                ).fetchone()
                if not row.pop("same_request"):
                    raise HTTPException(409, "Idempotency key already belongs to a different event")
                response.status_code = 200
            elif session is not None:
                conn.execute(
                    "UPDATE events SET demo_session = %s WHERE id = %s", (session, row["id"])
                )
                limit_demo_events(conn, session)
    except DataError as exc:
        raise HTTPException(422, "Event contains data PostgreSQL cannot store as JSON") from exc
    if session is not None:
        request.app.state.demo_worker.wake.set()
    response.headers["Location"] = f"/api/events/{row['id']}"
    return row


@app.get("/api/events")
def list_events(
    request: Request,
    status: Literal["pending", "delivered", "failed"] | None = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 40,
):
    session = session_id(request)
    filters = []
    values = []
    if session is not None:
        filters.append("demo_session = %s")
        values.append(session)
    if status is not None:
        filters.append("status = %s")
        values.append(status)
    where = "WHERE " + " AND ".join(filters) if filters else ""
    with request.app.state.pool.connection() as conn:
        return conn.execute(
            f"""
            SELECT {EVENT_FIELDS} FROM events {where}
            ORDER BY created_at DESC, id DESC LIMIT %s
            """,
            (*values, limit),
        ).fetchall()


@app.get("/api/events/{event_id}")
def event_detail(event_id: UUID, request: Request):
    session = session_id(request)
    scope = "AND demo_session = %s" if session is not None else ""
    values = (event_id, session) if session is not None else (event_id,)
    with request.app.state.pool.connection() as conn:
        # One statement keeps status and attempt history on the same database snapshot.
        row = conn.execute(
            f"""
            SELECT {EVENT_FIELDS}, COALESCE(
                (SELECT jsonb_agg(to_jsonb(a) - 'event_id' ORDER BY a.number)
                 FROM attempts a WHERE a.event_id = events.id),
                '[]'::jsonb
            ) AS attempts
            FROM events WHERE id = %s {scope}
            """,
            values,
        ).fetchone()
    if row is None:
        raise HTTPException(404, "Event not found")
    return row


@app.get("/api/metrics")
def metrics(request: Request, hours: Annotated[int, Query(ge=1, le=168)] = 24):
    session = session_id(request)
    scope = "AND e.demo_session = %s" if session is not None else ""
    values = (hours, session) if session is not None else (hours,)
    with request.app.state.pool.connection() as conn:
        return conn.execute(
            f"""
            SELECT e.status, count(DISTINCT e.id) AS event_count,
                   count(a.number) AS attempt_count,
                   count(a.number) FILTER (
                       WHERE a.status_code IS NULL OR a.status_code NOT BETWEEN 200 AND 299
                   ) AS failed_attempt_count
            FROM events e
            LEFT JOIN attempts a ON a.event_id = e.id
            WHERE e.created_at >= now() - make_interval(hours => %s) {scope}
            GROUP BY e.status
            ORDER BY e.status
            """,
            values,
        ).fetchall()


web_root = Path(os.environ.get("WEB_ROOT", "web/dist"))
if web_root.is_dir():
    app.mount("/", StaticFiles(directory=web_root, html=True), name="dashboard")
