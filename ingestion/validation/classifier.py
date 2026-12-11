from enum import Enum


class EventCategory(str, Enum):
    MARKET = "market"
    CONTROL = "control"
    OPERATIONAL = "operational"
    UNKNOWN = "unknown"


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


def classify(event):
    event_type = event.get("type")

    if event_type in MARKET_TYPES:
        return EventCategory.MARKET

    if event_type in CONTROL_TYPES:
        return EventCategory.CONTROL

    if event_type in OPERATIONAL_TYPES:
        return EventCategory.OPERATIONAL

    return EventCategory.UNKNOWN
