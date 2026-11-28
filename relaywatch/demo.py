import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from threading import Event, Thread
from time import monotonic
from uuid import UUID, uuid4

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from psycopg import Error

from .db import database_pool
from .worker import process_next

PUBLIC_DEMO = os.environ.get("RELAYWATCH_PUBLIC_DEMO") == "1"
SAMPLE_TOPIC = "invoice.paid"
SAMPLE_PAYLOAD = {"invoice": "INV-DEMO-0042", "amount_minor": 2500, "currency": "INR"}
SESSION_COOKIE = "relaywatch_demo"
LOGGER = logging.getLogger("uvicorn.error")
SCHEMA = Path(__file__).resolve().parent.parent / "db" / "001_initial.sql"


def session_id(request: Request) -> UUID | None:
    if not PUBLIC_DEMO:
        return None
    try:
        return UUID(request.cookies.get(SESSION_COOKIE, ""))
    except ValueError as exc:
        raise HTTPException(403, "Open the dashboard to start a demo session") from exc


async def demo_requests(request: Request, call_next):
    if request.method == "POST" and (
        request.url.path == "/api/events" or request.url.path.startswith("/receive/")
    ):
        length = request.headers.get("content-length", "")
        if not length.isascii() or not length.isdigit() or len(length) > 5:
            return JSONResponse({"detail": "A valid Content-Length is required"}, status_code=411)
        if int(length) > 4096:
            return JSONResponse({"detail": "Request exceeds 4 KiB"}, status_code=413)

    response = await call_next(request)
    if request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store"
    if request.url.path in ("/", "/index.html", "/docs"):
        response.headers["Cache-Control"] = "no-store"
        try:
            session_id(request)
        except HTTPException:
            response.set_cookie(
                SESSION_COOKIE, str(uuid4()), max_age=86_400, httponly=True, secure=True
            )
    return response


def limit_demo_events(conn, session: UUID):
    totals = conn.execute(
        """
        SELECT count(*) AS total,
               count(*) FILTER (WHERE demo_session = %s) AS session_total
        FROM events WHERE demo_session IS NOT NULL AND created_at >= now() - interval '1 hour'
        """,
        (session,),
    ).fetchone()
    if totals["total"] > 120 or totals["session_total"] > 20:
        raise HTTPException(429, "Demo limit reached. Try again later.")


class DemoWorker:
    def __init__(self, pool, secret: bytes, port: str):
        self.pool = pool
        self.secret = secret
        self.url = f"http://127.0.0.1:{port}"
        self.wake = Event()
        self.stop = Event()
        self.thread = Thread(target=self.run, name="relaywatch-demo-worker", daemon=True)

    def run(self):
        with httpx.Client(base_url=self.url, timeout=2.0, trust_env=False) as client:
            # Uvicorn opens its listener after the application's startup hook.
            while not self.stop.is_set():
                try:
                    if client.get("/healthz").status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                self.stop.wait(0.2)

            prune_at = monotonic()
            while not self.stop.is_set():
                self.wake.clear()
                try:
                    with self.pool.connection(timeout=8) as conn:
                        if monotonic() >= prune_at:
                            self.prune(conn)
                            prune_at = monotonic() + 3600
                        processed = process_next(conn, client, self.secret)
                        if processed:
                            continue
                        delay = conn.execute(
                            """
                            SELECT extract(epoch FROM min(next_attempt_at) - now()) AS seconds
                            FROM events WHERE status = 'pending'
                            """
                        ).fetchone()["seconds"]
                    self.wake.wait(None if delay is None else max(0.1, float(delay)))
                except Error as exc:
                    LOGGER.warning("RelayWatch queue temporarily unavailable (%s)", type(exc).__name__)
                    self.wake.wait(10)

    @staticmethod
    def prune(conn):
        old = conn.execute(
            """
            SELECT id FROM events
            WHERE demo_session IS NOT NULL AND status != 'pending'
              AND created_at < now() - interval '1 day'
            """
        ).fetchall()
        if old:
            ids = [event["id"] for event in old]
            conn.execute("DELETE FROM receipts WHERE event_id = ANY(%s)", (ids,))
            conn.execute("DELETE FROM attempts WHERE event_id = ANY(%s)", (ids,))
            conn.execute("DELETE FROM events WHERE id = ANY(%s)", (ids,))


@asynccontextmanager
async def demo_lifespan(app: FastAPI):
    secret = os.environ["RELAY_SIGNING_SECRET"].encode()
    if len(secret) < 32:
        raise RuntimeError("RELAY_SIGNING_SECRET needs at least 32 bytes in the public demo")
    pool = database_pool(min_size=0)
    pool.open()
    try:
        with pool.connection(timeout=25) as conn:
            conn.execute(SCHEMA.read_text())
            conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS demo_session UUID")
            conn.execute(
                "CREATE INDEX IF NOT EXISTS events_demo_session_created_idx "
                "ON events (demo_session, created_at DESC, id DESC)"
            )
        app.state.pool = pool
        worker = DemoWorker(pool, secret, os.environ.get("PORT", "8000"))
        app.state.demo_worker = worker
        worker.thread.start()
        try:
            yield
        finally:
            worker.stop.set()
            worker.wake.set()
            worker.thread.join(timeout=3)
    finally:
        pool.close()
