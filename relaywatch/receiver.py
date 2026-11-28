import hmac
import json
import os
from uuid import UUID

from fastapi import FastAPI, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from .db import lifespan
from .events import Scenario
from .worker import sign

app = FastAPI(title="RelayWatch demo receiver", lifespan=lifespan)


def record_receipt(pool, event_id: UUID) -> bool:
    with pool.connection() as conn:
        return conn.execute(
            "INSERT INTO receipts (event_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING event_id",
            (event_id,),
        ).fetchone() is not None


@app.post("/receive/{scenario}")
async def receive(scenario: Scenario, request: Request):
    body = await request.body()
    secret = os.environ["RELAY_SIGNING_SECRET"].encode()
    signature = request.headers.get("X-Relay-Signature", "").encode("latin-1")
    if not hmac.compare_digest(sign(secret, body).encode(), signature):
        raise HTTPException(401, "Invalid signature")
    try:
        event_id = UUID(request.headers["X-Event-ID"])
        number = int(request.headers["X-Delivery-Attempt"])
        if UUID(json.loads(body)["id"]) != event_id or number < 1:
            raise ValueError
    except (KeyError, TypeError, ValueError) as exc:
        raise HTTPException(422, "Invalid event metadata") from exc
    if scenario == Scenario.REJECTED:
        raise HTTPException(422, "Demo receiver rejected this event")
    if scenario == Scenario.TRANSIENT and number < 3:
        raise HTTPException(503, "Demo receiver unavailable")
    created = await run_in_threadpool(record_receipt, request.app.state.pool, event_id)
    return {"received": True, "duplicate": not created}
