"""Fixed-date, deterministic ad telemetry with repeatable anomalies and redeliveries."""

import base64
import json
import random
from datetime import date, timedelta

from .models import AdEvent

FIRST_DAY = date(2025, 1, 1)
DAYS = 14
CAMPAIGNS = ("brand-search", "retargeting", "prospecting", "shopping")


def generate_events(seed: int = 42) -> list[AdEvent]:
    rng = random.Random(seed)
    events = []
    for offset in range(DAYS):
        for index, campaign in enumerate(CAMPAIGNS):
            day = FIRST_DAY + timedelta(days=offset)
            clicks = rng.randint(110, 190) + index * 20
            conversions = rng.randint(10, 15) + index
            spend = conversions * rng.randint(9, 12)
            revenue = conversions * rng.randint(38, 50)
            if offset == DAYS - 1:
                if campaign == "brand-search":
                    spend = conversions * 30
                if campaign == "retargeting":
                    conversions, revenue = 0, 0
                if campaign == "prospecting":
                    revenue = spend // 2
            events.append(AdEvent(
                source="simulator",
                source_event_id=f"{seed}:{day}:{campaign}",
                campaign_id=campaign,
                metric_date=day,
                spend_micros=spend * 1_000_000,
                clicks=clicks,
                conversions=conversions,
                revenue_micros=revenue * 1_000_000,
            ))
    return events


def sample_pushes(seed: int = 42) -> list[dict]:
    events = generate_events(seed)
    messages = []
    for index in range(0, len(events), len(CAMPAIGNS)):
        batch = events[index:index + len(CAMPAIGNS)]
        payload = {"events": [event.model_dump(mode="json") for event in batch]}
        data = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode()
        messages.append({"message": {"messageId": str(index + 1), "data": data}})
    duplicate = {"message": {**messages[-1]["message"], "messageId": "republished"}}
    return [*messages, messages[0], duplicate]
