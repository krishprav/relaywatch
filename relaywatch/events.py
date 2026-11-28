import json
from enum import StrEnum

from pydantic import BaseModel, Field, JsonValue


class Scenario(StrEnum):
    OK = "ok"
    TRANSIENT = "transient"
    REJECTED = "rejected"


class EventRequest(BaseModel):
    topic: str = Field(min_length=1, max_length=96, pattern=r"^[a-z][a-z0-9._-]*$")
    payload: dict[str, JsonValue]
    scenario: Scenario = Scenario.OK


def json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode()
