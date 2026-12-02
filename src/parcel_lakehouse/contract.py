"""Event contract v1: the single definition of what a valid event looks like.

validate(raw) takes UNTRUSTED input (a str line or a dict) and returns
    (Event, [])            if valid
    (None, [error codes])  if not
It never raises on bad input: a malformed event is data to quarantine, not a crash.

Error codes are stable strings so later milestones can count and quarantine them.
"""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass
from datetime import datetime

from parcel_lakehouse.opdb import VALID_STATUSES

CONTRACT_FIELDS = ("event_id", "package_id", "entity_version", "event_time",
                   "event_type", "schema_version", "payload")
EVENT_TYPES = frozenset({"PACKAGE_STATUS_CHANGED", "PACKAGE_STATUS_CORRECTED"})
SUPPORTED_SCHEMA_VERSIONS = frozenset({1})
PACKAGE_ID_RE = re.compile(r"^PKG-\d{6}$")
INT64_MAX = 2**63 - 1   # Iceberg "long"; a bigger version would poison the sink (M5)


@dataclass(frozen=True)
class Event:
    event_id: str
    package_id: str
    entity_version: int
    event_time: str
    event_type: str
    schema_version: int
    payload: dict

    def to_json(self) -> str:
        """Canonical form: sorted keys, no spaces, so equal events = equal bytes."""
        return json.dumps(self.__dict__, sort_keys=True, separators=(",", ":"))


def _is_int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)  # True is an int in Python!


def _is_utc_iso(x) -> bool:
    if not isinstance(x, str):
        return False
    try:
        dt = datetime.fromisoformat(x)
    except ValueError:
        return False
    return dt.utcoffset() is not None and dt.utcoffset().total_seconds() == 0


def _is_uuid(x) -> bool:
    try:
        return isinstance(x, str) and str(uuid.UUID(x)) == x
    except ValueError:
        return False


def validate(raw: str | bytes | dict) -> tuple[Event | None, list[str]]:
    if isinstance(raw, (str, bytes)):
        try:
            raw = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return None, ["NOT_JSON"]
    if not isinstance(raw, dict):
        return None, ["NOT_OBJECT"]

    errors: list[str] = []
    missing = [f for f in CONTRACT_FIELDS if f not in raw]
    errors += [f"MISSING:{f}" for f in missing]
    extra = sorted(set(raw) - set(CONTRACT_FIELDS))
    errors += [f"UNKNOWN_FIELD:{f}" for f in extra]  # v1 is strict; M10 revisits this
    if missing:
        return None, errors

    if not _is_uuid(raw["event_id"]):
        errors.append("BAD:event_id")
    if not (isinstance(raw["package_id"], str) and PACKAGE_ID_RE.match(raw["package_id"])):
        errors.append("BAD:package_id")
    if not (_is_int(raw["entity_version"]) and 1 <= raw["entity_version"] <= INT64_MAX):
        errors.append("BAD:entity_version")
    if not _is_utc_iso(raw["event_time"]):
        errors.append("BAD:event_time")
    if raw["event_type"] not in EVENT_TYPES:
        errors.append("BAD:event_type")
    if raw["schema_version"] not in SUPPORTED_SCHEMA_VERSIONS or not _is_int(raw["schema_version"]):
        errors.append("UNSUPPORTED_SCHEMA_VERSION")

    p = raw["payload"]
    if not isinstance(p, dict):
        errors.append("BAD:payload")
    else:
        if p.get("status") not in VALID_STATUSES:
            errors.append("BAD:payload.status")
        if "location" not in p or not (p["location"] is None or isinstance(p["location"], str)):
            errors.append("BAD:payload.location")
        allowed = {"status", "location"}
        if raw["event_type"] == "PACKAGE_STATUS_CORRECTED":
            allowed |= {"corrects_version", "effective_time", "reason"}
            cv = p.get("corrects_version")
            if not (_is_int(cv) and _is_int(raw["entity_version"]) and 1 <= cv < raw["entity_version"]):
                errors.append("BAD:payload.corrects_version")
            if not _is_utc_iso(p.get("effective_time")):
                errors.append("BAD:payload.effective_time")
            if not isinstance(p.get("reason"), str):
                errors.append("BAD:payload.reason")
        errors += [f"UNKNOWN_FIELD:payload.{k}" for k in sorted(set(p) - allowed)]

    if errors:
        return None, errors
    return Event(**{f: raw[f] for f in CONTRACT_FIELDS}), []
