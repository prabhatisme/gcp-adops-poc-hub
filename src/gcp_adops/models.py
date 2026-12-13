"""Strict telemetry contracts and transport-independent event identity."""

import base64
import hashlib
import json
from datetime import date, datetime
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator
from pydantic.types import AwareDatetime

MAX_EVENTS = 250
MAX_BODY_BYTES = 512 * 1024
Identifier = Annotated[str, Field(min_length=1, max_length=120, pattern=r"^[A-Za-z0-9_.:-]+$")]
Counter = Annotated[int, Field(ge=0, le=1_000_000_000)]
Micros = Annotated[int, Field(ge=0, le=1_000_000_000_000)]


class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)


class AdEvent(StrictModel):
    source: Identifier
    source_event_id: Identifier
    campaign_id: Identifier
    metric_date: date
    spend_micros: Micros
    clicks: Counter
    conversions: Counter
    revenue_micros: Micros

    @property
    def event_id(self) -> str:
        return stable_id(self.source, self.source_event_id)


Events = Annotated[list[AdEvent], Field(min_length=1, max_length=MAX_EVENTS)]


class EventBatch(StrictModel):
    events: Events


def _transport_aliases(value: object, names: dict[str, str]) -> object:
    if not isinstance(value, dict):
        return value
    normalized = dict(value)
    for snake, camel in names.items():
        if snake in normalized:
            alternate = normalized.pop(snake)
            if camel in normalized and normalized[camel] != alternate:
                raise ValueError(f"conflicting aliases for {camel}")
            normalized[camel] = alternate
    return normalized


class PubSubMessage(StrictModel):
    data: Annotated[str, Field(min_length=1, max_length=MAX_BODY_BYTES)]
    message_id: Annotated[str, Field(alias="messageId", min_length=1, max_length=256)]
    attributes: dict[str, str] = Field(default_factory=dict)
    publish_time: AwareDatetime | None = Field(default=None, alias="publishTime")
    ordering_key: str = Field(default="", alias="orderingKey")

    @field_validator("publish_time", mode="before")
    @classmethod
    def parse_publish_time(cls, value: object) -> object:
        return datetime.fromisoformat(value) if isinstance(value, str) else value

    @model_validator(mode="before")
    @classmethod
    def normalize_names(cls, value: object) -> object:
        return _transport_aliases(value, {
            "message_id": "messageId", "publish_time": "publishTime", "ordering_key": "orderingKey",
        })


class PubSubEnvelope(StrictModel):
    message: PubSubMessage
    subscription: str | None = None
    delivery_attempt: int | None = Field(default=None, alias="deliveryAttempt", ge=1)

    @model_validator(mode="before")
    @classmethod
    def normalize_names(cls, value: object) -> object:
        return _transport_aliases(value, {"delivery_attempt": "deliveryAttempt"})


Payload = TypeAdapter(PubSubEnvelope | EventBatch | Events | AdEvent)
EventPayload = TypeAdapter(EventBatch | Events | AdEvent)


def decode_event_payload(body: bytes) -> list[AdEvent]:
    value = Payload.validate_json(body)
    if isinstance(value, PubSubEnvelope):
        decoded = base64.b64decode(value.message.data, validate=True)
        value = EventPayload.validate_json(decoded)
    if isinstance(value, EventBatch):
        return value.events
    return value if isinstance(value, list) else [value]


def stable_id(*parts: str) -> str:
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


class SyncRequest(StrictModel):
    as_of: date | None = None

    @field_validator("as_of", mode="before")
    @classmethod
    def parse_date(cls, value: object) -> object:
        if isinstance(value, str):
            parsed = date.fromisoformat(value)
            if value != parsed.isoformat():
                raise ValueError("as_of must use YYYY-MM-DD")
            return parsed
        return value
