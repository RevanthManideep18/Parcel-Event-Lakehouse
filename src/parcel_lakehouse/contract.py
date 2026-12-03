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
EVENT_TYPES = frozenset({"PACKAGE_STATUS_CHANGED", "PACKAGE_STATUS_CORRECTED", "CONFLICT_RESOLVED"})


@dataclass(frozen=True)
class FieldSpec:
    """One payload field: which JSON types it may have, whether it must be present,
    and (for ints) an allowed range. Data, not code, so versions can be compared."""
    types: tuple[str, ...]
    required: bool = True
    min: int | None = None
    max: int | None = None


_BASE = {"status": FieldSpec(("status",)), "location": FieldSpec(("str", "null"))}
_CORR = {"corrects_version": FieldSpec(("int",)), "effective_time": FieldSpec(("utc_ts",)),
         "reason": FieldSpec(("str",))}
# M10, v2: an OPTIONAL package weight. Producers may send it; v1 producers keep working.
_V2 = {"weight_grams": FieldSpec(("int",), required=False, min=1, max=100_000)}

# v3: a NEW EVENT TYPE (add-only). A human's decision about a CONFLICT, recorded through the
# outbox like any other event, so every replay applies it the same way. It carries no status:
# it narrows one earlier version's candidates to the chosen event (projections.py).
_RESOLVED = {"resolves_version": FieldSpec(("int",)), "chosen_event_id": FieldSpec(("uuid",)),
             "reason": FieldSpec(("str",)), "decided_by": FieldSpec(("str",))}

PAYLOAD_SPECS: dict[int, dict[str, dict[str, FieldSpec]]] = {
    1: {"PACKAGE_STATUS_CHANGED": _BASE, "PACKAGE_STATUS_CORRECTED": _BASE | _CORR},
    2: {"PACKAGE_STATUS_CHANGED": _BASE | _V2, "PACKAGE_STATUS_CORRECTED": _BASE | _CORR | _V2},
    3: {"PACKAGE_STATUS_CHANGED": _BASE | _V2, "PACKAGE_STATUS_CORRECTED": _BASE | _CORR | _V2,
        "CONFLICT_RESOLVED": _RESOLVED},
}
BACK_REFERENCES = ("corrects_version", "resolves_version")   # must point to an EARLIER version
SUPPORTED_SCHEMA_VERSIONS = frozenset(PAYLOAD_SPECS)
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


_TYPE_CHECKS = {
    "str": lambda v: isinstance(v, str),
    "null": lambda v: v is None,
    "int": lambda v: _is_int(v),
    "utc_ts": lambda v: _is_utc_iso(v),
    "status": lambda v: v in VALID_STATUSES,
    "uuid": lambda v: _is_uuid(v),
}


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
    by_type = PAYLOAD_SPECS.get(raw["schema_version"], {}) if _is_int(raw["schema_version"]) else {}
    spec = by_type.get(raw["event_type"])
    if by_type and raw["event_type"] in EVENT_TYPES and spec is None:
        errors.append("BAD:event_type")          # a real type, but not in THIS version (e.g. v1 + v3 type)
    if not isinstance(p, dict):
        errors.append("BAD:payload")
    elif spec is not None:                       # unknown version/type already reported above
        for name, fs in spec.items():
            if name not in p:
                if fs.required:
                    errors.append(f"BAD:payload.{name}")
                continue
            v = p[name]
            ok = any(_TYPE_CHECKS[t](v) for t in fs.types)
            if ok and _is_int(v) and ((fs.min is not None and v < fs.min) or
                                      (fs.max is not None and v > fs.max)):
                ok = False
            if not ok:
                errors.append(f"BAD:payload.{name}")
        for ref in BACK_REFERENCES:                 # cross-field rule: must point backwards
            if ref in spec and f"BAD:payload.{ref}" not in errors:
                cv = p.get(ref)
                if not (_is_int(raw["entity_version"]) and 1 <= cv < raw["entity_version"]):
                    errors.append(f"BAD:payload.{ref}")
        errors += [f"UNKNOWN_FIELD:payload.{k}" for k in sorted(set(p) - set(spec))]

    if errors:
        return None, errors
    return Event(**{f: raw[f] for f in CONTRACT_FIELDS}), []
