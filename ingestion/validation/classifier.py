
from enum import Enum


class EventCategory(str, Enum):
    MARKET = "market"
    CONTROL = "control"
    OPERATIONAL = "operational"
    UNKNOWN = "unknown"


# Coinbase Exchange event types

MARKET_TYPES = {
    "match",
    "ticker",
    "last_match",
    "received",
    "open",
    "done",
    "change",
    "activate",
    "snapshot",
    "l2update"
}

CONTROL_TYPES = {
    "error",
    "subscriptions"
}

OPERATIONAL_TYPES = {
    "heartbeat"
}


# Coinbase Advanced Trade channels

MARKET_CHANNELS = {
    "l2_data",
    "market_trades",
    "ticker",
    "ticker_batch"
}

CONTROL_CHANNELS = {
    "subscriptions",
    "error"
}

OPERATIONAL_CHANNELS = {
    "heartbeats"
}


def classify(event):
    event_type = event.get("type")
    channel = event.get("channel")

    if (
        event_type in CONTROL_TYPES
        or channel in CONTROL_CHANNELS
    ):
        return EventCategory.CONTROL

    if (
        event_type in MARKET_TYPES
        or channel in MARKET_CHANNELS
    ):
        return EventCategory.MARKET

    if (
        event_type in OPERATIONAL_TYPES
        or channel in OPERATIONAL_CHANNELS
    ):
        return EventCategory.OPERATIONAL

    return EventCategory.UNKNOWN
