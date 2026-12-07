"""Goods the shop no longer buys: the mark «Больше не закупаем».

The owner chose this on 2026-12-07 («Кнопкой на странице»). On /inventory's
«Дозаказ» a product, or a whole brand, can be marked as no longer bought. A
standing mark takes the good out of both assortment matrices
(`core/assortment_matrix.py`) and out of «Дозаказ»'s order. The page lists it
apart, under «Сняты с закупки», and can bring it back.

`app.purchase_stops` (revision 0045) holds the marks. This module is its one
writer.

- **A mark is a product or a brand**, never both. A brand mark covers every
  product whose brand is the same once both are casefolded and stripped
  (`brand_key`). That is judged here, in Python: the production database's
  ctype is C, where `lower()` leaves Cyrillic as it is.
- **A product's own mark comes before its brand's** (`Stops.of`). The page
  then says which mark stopped it, and what bringing it back takes.
- **At most one standing mark per product and per brand.** Two partial unique
  indexes hold it. Marking again what is marked answers the mark that
  stands, so a second press is not an error.
- **Bringing a good back sets `restored_at`.** A row is never deleted, so the
  table is the history of the decisions.
- **Who marked a good is stored, never served.** The page is told only
  whether it was the caller (`stoppedByMe`), as /marketing's promotions are.
- **A product's mark carries its name** from `bronze.products`, which keeps
  every product KeyCRM ever served: the page names a stopped good that has
  long left its list. A brand's mark has none.

Reads go through `core.pg_inventory_read`, after `require_revision()`. A
read that fails is the 503 naming `inventory` at the route. A write that
fails is the 500 it is.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, Iterable, Optional, Sequence, Tuple

from core.exceptions import ValidationError
from core.validators import validate_db_int

BRAND_MAX = 200
NOTE_MAX = 500
FIELDS = ("productId", "brand", "note")

_COLUMNS = "id, product_id, brand, note, stopped_by, stopped_at"

# A mark's columns and its product's name, in `stop_from_row`'s order, over
# `s`, a set of marks.
_NAMED = """
SELECT s.id, s.product_id, s.brand, s.note, s.stopped_by, s.stopped_at, p.name
FROM {marks} s
LEFT JOIN bronze.products p ON p.id = s.product_id
"""

# Every standing mark, oldest first.
STANDING_SQL = _NAMED.format(marks="app.purchase_stops") + """\
WHERE s.restored_at IS NULL
ORDER BY s.stopped_at, s.id
"""

_INSERT_SQL = f"""
WITH made AS (
    INSERT INTO app.purchase_stops (product_id, brand, brand_key, note, stopped_by)
    VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT DO NOTHING
    RETURNING {_COLUMNS}
)""" + _NAMED.format(marks="made")

_STANDING_PRODUCT_SQL = _NAMED.format(marks="app.purchase_stops") + """\
WHERE s.restored_at IS NULL AND s.product_id = $1
"""

_STANDING_BRAND_SQL = _NAMED.format(marks="app.purchase_stops") + """\
WHERE s.restored_at IS NULL AND s.brand_key = $1
"""

_RESTORE_SQL = """
UPDATE app.purchase_stops SET restored_at = now(), restored_by = $2
WHERE id = $1 AND restored_at IS NULL
RETURNING id
"""


def brand_key(brand: Optional[str]) -> str:
    """A brand as marks compare it: casefolded, with the spaces at its ends
    stripped."""
    return (brand or "").strip().casefold()


class StopNotFound(LookupError):
    """No standing mark has this id."""


@dataclass(frozen=True)
class StopIn:
    """A mark to make: a product or a brand, and why."""
    product_id: Optional[int]
    brand: Optional[str]
    note: Optional[str]


@dataclass(frozen=True)
class Stop:
    id: int
    product_id: Optional[int]
    brand: Optional[str]
    note: Optional[str]
    stopped_by: Optional[int]
    stopped_at: datetime
    name: Optional[str] = None      # the product's, from bronze.products

    def to_json(self, viewer: Optional[int]) -> Dict[str, Any]:
        """The mark as the page reads it: who made it only as «you» or not."""
        return {
            "id": self.id,
            "productId": self.product_id,
            "name": self.name,
            "brand": self.brand,
            "note": self.note,
            "stoppedAt": self.stopped_at.isoformat(),
            "stoppedByMe": viewer is not None and self.stopped_by == viewer,
        }


def stop_from_row(row: Sequence[Any]) -> Stop:
    """A row of `STANDING_SQL`: the mark's columns, then its product's name."""
    return Stop(
        id=int(row[0]),
        product_id=None if row[1] is None else int(row[1]),
        brand=row[2],
        note=row[3],
        stopped_by=None if row[4] is None else int(row[4]),
        stopped_at=row[5],
        name=row[6],
    )


@dataclass(frozen=True)
class Stops:
    """The standing marks, and which of them stops a good."""
    marks: Tuple[Stop, ...] = ()

    def of(self, product_id: Optional[int], brand: Optional[str]) -> Optional[Stop]:
        """The mark that stops this good: its own, else its brand's, else None."""
        if product_id is not None:
            for mark in self.marks:
                if mark.product_id == product_id:
                    return mark
        key = brand_key(brand)
        if key:
            for mark in self.marks:
                if mark.brand is not None and brand_key(mark.brand) == key:
                    return mark
        return None

    def stopped(self, product_id: Optional[int], brand: Optional[str]) -> bool:
        return self.of(product_id, brand) is not None


def from_rows(rows: Iterable[Sequence[Any]]) -> Stops:
    """`STANDING_SQL`'s rows."""
    return Stops(tuple(stop_from_row(row) for row in rows))


def _text(value: Any, field: str, limit: int) -> str:
    if not isinstance(value, str):
        raise ValidationError(field, "Must be a string", value)
    if "\x00" in value:
        raise ValidationError(field, "Must not contain a NUL character")
    value = value.strip()
    if len(value) > limit:
        raise ValidationError(field, f"At most {limit} characters")
    return value


def parse(payload: Any) -> StopIn:
    """A POST body: `{"productId": 447}` or `{"brand": "Orgahue"}`, with an
    optional `note`. Raises the ValidationError naming the field."""
    if not isinstance(payload, dict):
        raise ValidationError("body", "Must be a JSON object")
    for field in payload:
        if field not in FIELDS:
            raise ValidationError(str(field), "Unknown field")
    product_id, brand, note = (payload.get(field) for field in FIELDS)
    if (product_id is None) == (brand is None):
        raise ValidationError("productId", "Give either productId or brand")
    if product_id is not None:
        if isinstance(product_id, bool) or not isinstance(product_id, int) or product_id < 1:
            raise ValidationError("productId", "Must be a positive integer", product_id)
        validate_db_int(product_id, "productId")
    if brand is not None:
        brand = _text(brand, "brand", BRAND_MAX)
        if not brand_key(brand) or len(brand_key(brand)) > BRAND_MAX:
            raise ValidationError("brand", "Must name a brand")
    if note is not None:
        note = _text(note, "note", NOTE_MAX) or None
    return StopIn(product_id=product_id, brand=brand, note=note)


async def _pool():
    from core.pg import get_pool, require_revision

    pool = await get_pool()
    await require_revision()
    return pool


async def standing() -> Stops:
    """Every standing mark, read as the inventory tab reads."""
    from core import pg_inventory_read

    return from_rows(await pg_inventory_read.fetch(STANDING_SQL))


async def stop(data: StopIn, *, by: Optional[int]) -> Tuple[Stop, bool]:
    """Mark a good as no longer bought: the mark, and whether this call made
    it. A good marked already answers the mark that stands, with False."""
    key = brand_key(data.brand) if data.brand is not None else None
    pool = await _pool()
    async with pool.acquire() as conn:
        # Twice at most: a mark restored between the insert that met it and
        # the read of it leaves nothing standing, and the second insert makes it.
        for _ in range(2):
            row = await conn.fetchrow(_INSERT_SQL, data.product_id, data.brand, key,
                                      data.note, by)
            if row is not None:
                return stop_from_row(tuple(row)), True
            if data.product_id is not None:
                row = await conn.fetchrow(_STANDING_PRODUCT_SQL, data.product_id)
            else:
                row = await conn.fetchrow(_STANDING_BRAND_SQL, key)
            if row is not None:
                return stop_from_row(tuple(row)), False
    raise RuntimeError("the mark was restored twice while it was being made")


async def restore(stop_id: int, *, by: Optional[int]) -> None:
    """Bring a good back: the mark stops standing and stays in the history.
    StopNotFound when no standing mark has this id."""
    pool = await _pool()
    async with pool.acquire() as conn:
        restored = await conn.fetchval(_RESTORE_SQL, stop_id, by)
    if restored is None:
        raise StopNotFound(stop_id)
