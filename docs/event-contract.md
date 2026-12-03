# Event contract v1

Every event, wherever it is stored (outbox row, queue message, Iceberg row), has these fields.

| Field | Type | Set by | Meaning |
|---|---|---|---|
| `event_id` | string (UUID) | producer, at write time | Globally unique identity of this event. **The dedupe key.** Redelivering the same event keeps the same ID. |
| `package_id` | string, e.g. `PKG-000042` | producer | The entity the event is about. Fictional IDs only. |
| `entity_version` | int ≥ 1 | producer, inside the transaction | The package's state version after this change. Strictly +1 per change. Used to order events for one package. |
| `event_time` | ISO-8601 UTC | producer | When it happened in the real world (the scan), **as the producer's clock says**. May be earlier than when we hear about it, and may be wrong by the device's clock skew (see ADR-022). |
| `ingestion_time` | ISO-8601 UTC | **consumer** | When the lakehouse received it. Not in the outbox, because the producer can't know it. |
| `event_type` | string | producer | `PACKAGE_STATUS_CHANGED`, `PACKAGE_STATUS_CORRECTED` (M2), or `CONFLICT_RESOLVED` (v3) |
| `schema_version` | int | producer | Version of the payload's shape. v1 = `1`. |
| `payload` | JSON object | producer | depends on `event_type`, see below |

**Status enum (v1):** `CREATED`, `PICKED_UP`, `IN_TRANSIT`, `OUT_FOR_DELIVERY`, `DELIVERED`, `EXCEPTION`.

**Compatibility rules** (enforced from M10): you may add an optional field (backward compatible).
Removing a field, renaming one, changing its type, or adding a required field is incompatible and gets rejected.

## Payloads (schema_version 1)

**PACKAGE_STATUS_CHANGED**: `{"status": <enum>, "location": <string|null>}`

**PACKAGE_STATUS_CORRECTED** (a *revision*, M2):
`{"status": <enum>, "location": <string|null>, "corrects_version": <int < entity_version>, "effective_time": <UTC ISO>, "reason": <string>}`

A correction never overwrites history. It is a **new** entity version that points back at the version it fixes.
- `event_time`: when the correction was made (late).
- `effective_time`: when the corrected fact was actually true in the real world. Windowed metrics use this.

## Canonical form and validation
- On the wire, an event is one JSON object per line, keys sorted, no spaces (`Event.to_json`).
- `contract.validate(raw)` returns `(Event, [])` or `(None, [codes])`. Codes: `NOT_JSON`, `NOT_OBJECT`, `MISSING:<f>`, `UNKNOWN_FIELD:<f>`, `BAD:<f>`, `UNSUPPORTED_SCHEMA_VERSION`.
- Times must be ISO-8601 **with a UTC offset of zero**. A time without a timezone is rejected, because otherwise you can't tell which hour it means.
- v1 is **strict**: unknown fields are rejected. Allowing optional new fields safely is the subject of M10.

## Two different kinds of "same version" (important for M8)
| Situation | event_id | (package_id, entity_version) | payload | Meaning |
|---|---|---|---|---|
| Duplicate | same | same | same | the transport delivered it twice; harmless, drop it |
| Conflict | **different** | same | **different** | producer bug or split-brain; needs a policy |
| Correction | different | **new version** | points back via `corrects_version` | a real business revision |

## Contract versions (M10)
| schema_version | Change | Status |
|---|---|---|
| 1 | initial | supported |
| 2 | **adds optional** `payload.weight_grams` (int, 1..100000) to both event types | supported (producers since 11-03 12:00 in the demo data) |
| 3 | **adds a new event type** `CONFLICT_RESOLVED` (see below); v2 types unchanged | supported |
| 4+ | unknown | rejected as `UNSUPPORTED_SCHEMA_VERSION` → quarantine |

- A v1 event carrying `weight_grams` is invalid (`UNKNOWN_FIELD:payload.weight_grams`): v1 never had it.
- **Compatibility rule (add-only):** a new version may only add **optional** fields or new event types. Removing a field, changing its type, adding a required field, flipping optional↔required, or narrowing a range is rejected by `ContractRegistry.register()` (see `compatibility.py`).
- The specs are **data** (`contract.PAYLOAD_SPECS`), so versions can be compared mechanically.
- The raw table also has an optional `weight_grams` column (field ID 10), copied from the payload by the sink. The payload keeps the value too, and projections read it from there.

## CONFLICT_RESOLVED (schema_version 3)

A **human decision, recorded as an event**: "at version N of this package, the true event is E".
Written with `opdb.record_conflict_resolution()` through the outbox, in one transaction with the package row. The package's `entity_version` goes up by one; its status does not change.

**Payload:** `{"resolves_version": <int < entity_version>, "chosen_event_id": <uuid>, "reason": <string>, "decided_by": <string>}`. There's no `status`: it's rejected as `UNKNOWN_FIELD:payload.status`.

- **Only from v3.** A `CONFLICT_RESOLVED` event marked v1 or v2 is rejected as `BAD:event_type`. Until this change the validator silently skipped payload checks for a known type missing from its version.
- `event_time` = when the person decided (possibly weeks later). It's **not** a fact time, so the window watermark ignores it.
- **How projections apply it:** at version N, keep only the chosen event's content. The latest decision for a version wins; earlier ones stay in `proj_versions` as the audit trail. A decision naming an event that isn't one of version N's events changes nothing and appears in `unmatched_resolutions`. A decision never becomes a package status.
- **Why an event:** a fix made only downstream disappears on the next replay. A decision in the log is applied again by every replay.
- **Not supported:** "neither candidate is right". A person can only choose among events that were delivered. A wrong fact needs a `PACKAGE_STATUS_CORRECTED` from the source.
