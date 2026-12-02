"""Milestone 10: schema compatibility, at two levels.

1) EVENT CONTRACT (producer <-> consumer). Rule: ADD-ONLY ("full" compatibility).
   A new contract version may only add OPTIONAL payload fields (or new event types).
   Everything else is rejected, because some reader or some stored event breaks:

     remove a field            old readers expect it; replays of new data lack it
     change a field's type     old data no longer parses as the new type (and vice versa)
     add a REQUIRED field      every stored old event becomes invalid
     optional -> required      same, for old events that omitted it
     required -> optional      old consumers crash on events that omit it
     narrow an int range       old valid data becomes invalid

2) RAW ICEBERG TABLE. Iceberg itself refuses some changes (type change, new required
   column) but ACCEPTS others that would break *us*: dropping a column, or renaming one.
   Our incremental projection reads Parquet files directly with DuckDB, which matches
   columns by NAME (Iceberg matches by field ID). So our policy is again add-only:
   only `add_optional_column` is offered.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyiceberg.table import Table
from pyiceberg.types import IcebergType

from parcel_lakehouse.contract import PAYLOAD_SPECS, FieldSpec


class IncompatibleSchemaChange(ValueError):
    def __init__(self, violations: list[str]):
        super().__init__("; ".join(violations))
        self.violations = violations


Spec = dict[str, dict[str, FieldSpec]]       # event_type -> field -> FieldSpec


def check_contract_change(old: Spec, new: Spec) -> list[str]:
    """Return every reason the change is incompatible (empty list = compatible)."""
    v: list[str] = []
    for etype, old_fields in old.items():
        if etype not in new:
            v.append(f"{etype}: event type removed")
            continue
        new_fields = new[etype]
        for name, o in old_fields.items():
            n = new_fields.get(name)
            if n is None:
                v.append(f"{etype}.{name}: field removed")
                continue
            if set(n.types) != set(o.types):
                v.append(f"{etype}.{name}: type changed {o.types} -> {n.types}")
            if n.required != o.required:
                v.append(f"{etype}.{name}: {'optional -> required' if n.required else 'required -> optional'}")
            if n.min is not None and (o.min is None or n.min > o.min):
                v.append(f"{etype}.{name}: minimum narrowed {o.min} -> {n.min}")
            if n.max is not None and (o.max is None or n.max < o.max):
                v.append(f"{etype}.{name}: maximum narrowed {o.max} -> {n.max}")
        for name, n in new_fields.items():
            if name not in old_fields and n.required:
                v.append(f"{etype}.{name}: new field is REQUIRED (only optional additions allowed)")
    return sorted(set(v))


@dataclass
class ContractRegistry:
    """The versions consumers know. register() refuses incompatible versions."""
    versions: dict[int, Spec]

    @classmethod
    def current(cls) -> "ContractRegistry":
        return cls(dict(PAYLOAD_SPECS))

    @property
    def latest(self) -> int:
        return max(self.versions)

    def propose(self, spec: Spec) -> list[str]:
        return check_contract_change(self.versions[self.latest], spec)

    def register(self, version: int, spec: Spec) -> None:
        if version != self.latest + 1:
            raise ValueError(f"next version must be {self.latest + 1}, got {version}")
        violations = self.propose(spec)
        if violations:
            raise IncompatibleSchemaChange(violations)
        self.versions[version] = spec


# ---------------------------------------------------------------- raw table
def add_optional_column(table: Table, name: str, iceberg_type: IcebergType, doc: str) -> bool:
    """The ONLY raw-table change our readers support. Idempotent: returns False if the
    column already exists with the same type; refuses a clash."""
    existing = {f.name: f for f in table.schema().fields}
    if name in existing:
        f = existing[name]
        if f.field_type != iceberg_type or f.required:
            raise IncompatibleSchemaChange([f"column {name} exists as {f.field_type}"
                                            f"{' (required)' if f.required else ''}"])
        return False
    with table.update_schema() as u:
        u.add_column(name, iceberg_type, doc=doc)     # optional by default; old rows read NULL
    return True


def check_table_change(kind: str, column: str) -> None:
    """Policy check for any OTHER requested change. Iceberg would allow some of these."""
    reasons = {
        "drop": "dropping breaks readers that select it (projections parse `payload`) and "
                "loses data for replays",
        "rename": "our incremental reader matches Parquet columns by NAME; old files keep the "
                  "old name, so renamed columns would read as NULL",
        "change_type": "old files hold the old type",
        "make_required": "old rows may be NULL",
    }
    raise IncompatibleSchemaChange([f"{kind} {column}: {reasons.get(kind, 'not an add-only change')}"])
