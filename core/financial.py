"""The «Финансы» page (`/financial`, admins only): its rules, and nothing that reads.

One month of the business from four sources, set side by side month by
month: the revenue and the cost of goods sold the dashboard and /margin
already count, KeyCRM's payment journal (`core/finance_journal.py`), its
warehouse movements (`core/goods_movements.py`) and the statements of the
bank accounts connected to it (`core/bank_statement.py`). The owner approved
the page's mockup on 2026-12-21; its contract is what this module answers.
`core/repositories/financial.py` reads the sources, `assemble` decides what
they make, and every rule here is a pure function with a test of its own
(`tests/unit/test_financial.py`).

THE GROUPS ARE NUMBERS

The journal's expense types are filed into groups by their id
(`TYPE_GROUPS`), never by their name: a name is KeyCRM's to edit, and an id
filed nowhere is «other» rather than lost. Below the line, outside «Расходы»,
are the taxes and the investments; the suppliers' payments are the
warehouse block's, never an expense of the month.

NULL IS NOT ZERO

A figure nobody can know is null in the answer, never 0: a source whose
import has never succeeded (`ImportState.known`), the order expenses before
their history is across (`backfilled_at`), a month without a stock
snapshot, a share of nothing. A remainder is given only for a month whose
journal is complete (`completeness`) and whose every term is known.

WHAT THE PAGE MAY NOT SHOW

One group holds people's pay (`PRIVATE_GROUP`). A type of it whose month
holds one or two entries is not given (`hidden_types`), and when exactly one
type is hidden, the smallest other one goes with it, so that the group's
total minus the types shown never isolates one amount. The rule is the
month's own, and it decides a row's previous amount by the previous month's
rule. Nothing hidden is ordered by its amount either.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Dict, FrozenSet, Iterable, List, Mapping, Optional, Sequence, Tuple, Union
from zoneinfo import ZoneInfo

KYIV = ZoneInfo("Europe/Kyiv")
ZERO = Decimal(0)

Number = Union[Decimal, int]

# ─── The groups ──────────────────────────────────────────────────────────────

#: The groups of «Расходы», in the page's order. `internal` is the cost of
#: the internal shipments and `writeoffs` the warehouse's net write-offs; the
#: five between are the journal's types (and the order expenses' delivery).
GROUPS: Tuple[str, ...] = ("internal", "delivery", "team", "ads", "store", "other", "writeoffs")
DELIVERY = "delivery"
OTHER = "other"
TAXES = "taxes"
INVESTMENTS = "investments"
SUPPLIERS = "suppliers"
#: The groups a type row can carry, in the order the rows are listed: the
#: five journal groups of «Расходы», then the two below the line, then the
#: warehouse block's.
ROW_GROUPS: Tuple[str, ...] = ("delivery", "team", "ads", "store", "other",
                               TAXES, INVESTMENTS, SUPPLIERS)

#: KeyCRM's expense type id → its group, as the owner approved them
#: (2026-12-21). Any id not here is `OTHER`.
TYPE_GROUPS: Mapping[int, str] = {
    1: "delivery", 2: "delivery", 4: "delivery", 11: "delivery", 16: "delivery", 17: "delivery",
    9: "team", 3: "team", 24: "team", 28: "team", 25: "team", 27: "team", 29: "team",
    18: "ads", 21: "ads", 23: "ads",
    31: "store",
    19: "other", 13: "other", 10: "other", 20: "other", 26: "other", 22: "other",
    12: TAXES,
    30: INVESTMENTS,
    14: SUPPLIERS, 15: SUPPLIERS,
}

#: The salaries: the type whose presence says a month's journal is complete.
SALARY_TYPE_ID = 9
#: The months before a month that its salaries are judged against.
PRIOR_MONTHS = 6
#: The fewest non-zero prior months that make a median worth asking.
MIN_PRIOR = 3
#: A month's salaries below this share of the prior median are «low».
LOW_SHARE = Decimal("0.5")

#: The group whose small types are not shown, and the most entries a type of
#: it may hold in a month and still be hidden.
PRIVATE_GROUP = "team"
PRIVATE_MAX_ENTRIES = 2

#: Two opposite stock edits of one offer this close are one correction, not a
#: write-off and an arrival.
REVERSAL_WINDOW = timedelta(hours=24)
#: The days before the window whose edits are read for pairing only.
EDIT_MARGIN_DAYS = 3

ORDER_DELIVERY_KEY = "order_delivery"
UNTYPED_KEY = "untyped"
PARTIAL = "partial"
NO_SALARIES = "no_salaries"
LOW_SALARIES = "low_salaries"

#: The imports' rows in `meta.mirror_state`, each the `STATE_ROW` of its job;
#: and the order expenses' row, whose `backfilled_at` says their history is
#: across (`core.pg_expenses_read.backfilled`).
JOURNAL_TABLE = "bronze.finance_payments"
STOCK_TABLE = "bronze.goods_movements"
BANK_TABLE = "bronze.bank_transactions"
ORDER_EXPENSES_TABLE = "bronze.expenses"
#: The answer's `imports` block: its key → the import's row.
IMPORTS: Mapping[str, str] = {"journal": JOURNAL_TABLE, "stock": STOCK_TABLE, "bank": BANK_TABLE}
STATE_TABLES: Tuple[str, ...] = (JOURNAL_TABLE, STOCK_TABLE, BANK_TABLE, ORDER_EXPENSES_TABLE)


def group_of(type_id: Optional[int]) -> str:
    """The group of an expense type, by its id; an unknown or absent id is
    «other»."""
    if type_id is None:
        return OTHER
    return TYPE_GROUPS.get(type_id, OTHER)


# ─── Months, the window and money ────────────────────────────────────────────


def kyiv_today(now: Optional[datetime] = None) -> date:
    """Today in Kyiv."""
    moment = now or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(KYIV).date()


def month_of(day: date) -> str:
    return f"{day.year:04d}-{day.month:02d}"


def shift_month(month: str, count: int) -> str:
    """`month` moved by `count` months, either way."""
    year, number = int(month[:4]), int(month[5:7])
    index = year * 12 + (number - 1) + count
    return f"{index // 12:04d}-{index % 12 + 1:02d}"


def first_day(month: str) -> date:
    return date(int(month[:4]), int(month[5:7]), 1)


def last_day(month: str) -> date:
    return first_day(shift_month(month, 1)) - timedelta(days=1)


def kyiv_midnight(day: date) -> datetime:
    """The instant a Kyiv day starts: the bound a `TIMESTAMPTZ` is read by."""
    return datetime(day.year, day.month, day.day, tzinfo=KYIV)


@dataclass(frozen=True)
class Window:
    """`months` calendar months up to the current one, which is still going."""

    today: date
    months: Tuple[str, ...]

    @classmethod
    def ending(cls, today: date, count: int) -> "Window":
        if count < 1:
            raise ValueError(f"a window holds at least one month, not {count}")
        last = month_of(today)
        return cls(today, tuple(shift_month(last, k - count + 1) for k in range(count)))

    @property
    def partial_month(self) -> str:
        return self.months[-1]

    @property
    def start(self) -> date:
        return first_day(self.months[0])

    @property
    def end(self) -> date:
        return last_day(self.months[-1])

    @property
    def before_start(self) -> date:
        """The first day of the month before the window: what a first
        month's previous amounts and stock are read from."""
        return first_day(shift_month(self.months[0], -1))

    @property
    def journal_start(self) -> date:
        """The journal is read `PRIOR_MONTHS` earlier, for the first months'
        completeness."""
        return first_day(shift_month(self.months[0], -PRIOR_MONTHS))

    @property
    def edits_start(self) -> date:
        """Edits from a few days before the window pair with edits inside it."""
        return self.start - timedelta(days=EDIT_MARGIN_DAYS)

    @property
    def upper(self) -> datetime:
        """The instant after the window's last day."""
        return kyiv_midnight(self.end + timedelta(days=1))

    @property
    def tomorrow(self) -> datetime:
        """The instant after today: no freshness date lies beyond it."""
        return kyiv_midnight(self.today + timedelta(days=1))


def whole(value: Optional[Number]) -> Optional[int]:
    """Whole units, half away from zero; None stays None. Applied to a sum,
    never to its terms."""
    if value is None:
        return None
    return int(Decimal(value).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _total(values: Iterable[Optional[Decimal]]) -> Optional[Decimal]:
    """The sum, or None when any term is unknown."""
    total = ZERO
    for value in values:
        if value is None:
            return None
        total += value
    return total


# ─── The rules ───────────────────────────────────────────────────────────────


def cogs_sold(cogs_all: Decimal, cogs_internal: Decimal) -> Decimal:
    """The cost of the goods sold, which the tile and the bridge show: every
    sales type's but the internal shipments', which are an expense
    («internal») of their own."""
    return cogs_all - cogs_internal


def _median(values: Sequence[Decimal]) -> Decimal:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2


def completeness(month: str, partial_month: str,
                 salaries: Optional[Mapping[str, Decimal]]) -> Tuple[bool, Optional[str]]:
    """Whether `month`'s journal is complete, and if not, why.

    The month still going never is (`partial`). Otherwise its salaries are
    judged against the non-zero salaries of the `PRIOR_MONTHS` before it:
    with `MIN_PRIOR` of them or more, the month is complete when its own are
    at least `LOW_SHARE` of their median; with fewer, when it has any. A
    month with none is `no_salaries`, one with too few `low_salaries`.
    `salaries` is None when the journal cannot be read at all: no salaries
    are held, so the month is `no_salaries`.
    """
    if month == partial_month:
        return False, PARTIAL
    if salaries is None:
        return False, NO_SALARIES
    salary = salaries.get(month, ZERO)
    prior = [s for s in (salaries.get(shift_month(month, -k), ZERO)
                         for k in range(1, PRIOR_MONTHS + 1)) if s != 0]
    if len(prior) >= MIN_PRIOR:
        complete = salary >= LOW_SHARE * _median(prior)
    else:
        complete = salary > 0
    if complete:
        return True, None
    return False, (NO_SALARIES if salary <= 0 else LOW_SALARIES)


@dataclass(frozen=True)
class TypeMonth:
    """One expense type's month in the journal: the sum and how many entries
    made it."""

    amount: Decimal
    entries: int


def hidden_types(types: Mapping[Optional[int], TypeMonth]) -> FrozenSet[Optional[int]]:
    """The types of `PRIVATE_GROUP` whose month total is not given.

    A type of it with one or two entries in the month is hidden. When that
    hides exactly one, the smallest visible non-zero type of the group goes
    with it (the lower id on a tie): otherwise the group's total, which is
    always given, less the types shown would be the hidden one's amount.
    """
    private = [t for t in types if group_of(t) == PRIVATE_GROUP]
    hidden = {t for t in private if 1 <= types[t].entries <= PRIVATE_MAX_ENTRIES}
    if len(hidden) == 1:
        shown = [(types[t].amount, t) for t in private
                 if t is not None and t not in hidden and types[t].amount != 0]
        if shown:
            hidden.add(min(shown)[1])
    return frozenset(hidden)


def is_missing(amount: Optional[Decimal], previous: Optional[Decimal], partial: bool) -> bool:
    """The amber row: nothing this month where the month before had
    something. Never in the month still going, and never against a previous
    month nobody can know."""
    if partial or amount is None or previous is None:
        return False
    return amount == 0 and previous > 0


# ─── The warehouse's edits ───────────────────────────────────────────────────


@dataclass(frozen=True)
class EditLine:
    """One position of a stock edit: its quantity signed, valued at the
    purchase price it was read with (0 when it has none), and the Kyiv month
    of its movement."""

    line_id: int
    offer_id: int
    quantity: int
    purchased_price: Decimal
    created_at: datetime
    month: str

    @property
    def value(self) -> Decimal:
        return self.purchased_price * abs(self.quantity)


def reversed_edit_lines(lines: Iterable[EditLine],
                        window: timedelta = REVERSAL_WINDOW) -> FrozenSet[int]:
    """The edit lines that undo each other, by line id.

    A negative line and a positive line of the same offer with exactly the
    opposite quantity, made within `window` of each other (inclusive), in any
    warehouse, are one correction. Each line pairs at most once, greedily by
    time: the closest candidate pair first, a tie by the negative line's id,
    then the positive line's; a pair one of whose lines is already taken is
    skipped. `s_g_edit_reversals.sql`'s walk, which measured it.
    """
    by_offer: Dict[int, List[EditLine]] = defaultdict(list)
    for line in lines:
        if line.quantity != 0:
            by_offer[line.offer_id].append(line)
    candidates: List[Tuple[timedelta, int, int]] = []
    for offer_lines in by_offer.values():
        positives = [p for p in offer_lines if p.quantity > 0]
        for n in (n for n in offer_lines if n.quantity < 0):
            for p in positives:
                if p.quantity == -n.quantity:
                    gap = abs(p.created_at - n.created_at)
                    if gap <= window:
                        candidates.append((gap, n.line_id, p.line_id))
    candidates.sort()
    taken: set[int] = set()
    for _gap, negative, positive in candidates:
        if negative in taken or positive in taken:
            continue
        taken.update((negative, positive))
    return frozenset(taken)


@dataclass(frozen=True)
class EditTotals:
    """A month's edits valued: the write-offs (negative lines) and the
    arrivals entered as edits (positive lines), gross and net of reversals."""

    writeoffs_gross: Decimal = ZERO
    writeoffs_net: Decimal = ZERO
    arrivals_gross: Decimal = ZERO
    arrivals_net: Decimal = ZERO


def edit_totals(lines: Iterable[EditLine], reversed_ids: FrozenSet[int]) -> Dict[str, EditTotals]:
    """Each month's edits, every line counted in its own movement's month."""
    sums: Dict[str, List[Decimal]] = defaultdict(lambda: [ZERO, ZERO, ZERO, ZERO])
    for line in lines:
        if line.quantity == 0:
            continue
        cell = sums[line.month]
        base = 0 if line.quantity < 0 else 2
        cell[base] += line.value
        if line.line_id not in reversed_ids:
            cell[base + 1] += line.value
    return {month: EditTotals(*cell) for month, cell in sums.items()}


# ─── What is read ────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class ImportState:
    """An import's row in `meta.mirror_state`."""

    last_ok_at: Optional[datetime] = None
    failures_since_ok: int = 0
    backfilled_at: Optional[datetime] = None

    @property
    def known(self) -> bool:
        """It has succeeded once: what it holds is a source, not a guess."""
        return self.last_ok_at is not None


@dataclass(frozen=True)
class Receipts:
    """A month's receipts: at the document's price, and the lines the
    document left at 0 valued at their purchase price (the estimate)."""

    doc: Decimal = ZERO
    estimated: Decimal = ZERO


@dataclass(frozen=True)
class BankMonth:
    """A month of one currency on the connected accounts: what came in, what
    went out (both positive), and the part of the outflow a live journal
    entry points at."""

    inflow: Decimal = ZERO
    outflow: Decimal = ZERO
    outflow_linked: Decimal = ZERO


@dataclass(frozen=True)
class Inputs:
    """Everything `assemble` needs, as the repository reads it.

    The maps are keyed by month (`YYYY-MM`); a month absent from one is a
    month with nothing in it, but for `stock_value`, where it is a month
    without a snapshot, whose stock nobody knows. The journal map holds the
    window and the `PRIOR_MONTHS` before it; the order expenses and the stock
    values the window and the month before it.
    """

    window: Window
    revenue: Mapping[str, Decimal]
    cogs_all: Mapping[str, Decimal]
    cogs_internal: Mapping[str, Decimal]
    order_expenses: Mapping[str, Decimal]
    journal: Mapping[str, Mapping[Optional[int], TypeMonth]]
    type_names: Mapping[int, str]
    receipts: Mapping[str, Receipts]
    edit_lines: Sequence[EditLine]
    stock_value: Mapping[str, Decimal]
    bank: Mapping[str, Mapping[str, BankMonth]]
    freshness: Mapping[str, Optional[date]]
    imports: Mapping[str, ImportState]


# ─── The answer ──────────────────────────────────────────────────────────────


def _group_sums(types: Mapping[Optional[int], TypeMonth]) -> Dict[str, Decimal]:
    sums = {group: ZERO for group in ROW_GROUPS}
    for type_id, cell in types.items():
        sums[group_of(type_id)] += cell.amount
    return sums


def _type_key(type_id: Optional[int]) -> str:
    return UNTYPED_KEY if type_id is None else f"t{type_id}"


def _row(key: str, type_id: Optional[int], name: Optional[str], group: str, *,
         amount: Optional[Decimal], previous: Optional[Decimal], prev_month: str,
         partial: bool, hidden: bool = False, hidden_before: bool = False) -> Dict[str, Any]:
    missing = is_missing(amount, previous, partial)
    previous_shown = None if hidden_before else whole(previous)
    return {
        "key": key, "type_id": type_id, "name": name, "group": group,
        "amount": None if hidden else whole(amount),
        "prev_amount": previous_shown,
        "hidden": hidden, "missing": missing,
        "last_month": prev_month if missing else None,
        "last_amount": previous_shown if missing else None,
    }


def _row_order(row: Dict[str, Any]) -> Tuple[Any, ...]:
    """By group, the rows shown first and by size, the hidden ones last and
    by key alone: their order must say nothing of their amounts."""
    group = ROW_GROUPS.index(row["group"])
    if row["hidden"]:
        return (group, 1, 0, 0, row["key"])
    return (group, 0, -(row["amount"] or 0), -(row["prev_amount"] or 0), row["key"])


def type_rows(month: str, *, partial: bool,
              journal: Optional[Mapping[str, Mapping[Optional[int], TypeMonth]]],
              hidden: Mapping[str, FrozenSet[Optional[int]]],
              order_expenses: Optional[Mapping[str, Decimal]],
              type_names: Mapping[int, str]) -> List[Dict[str, Any]]:
    """A month's rows: the order expenses, always, and every journal type
    with an amount this month or the month before."""
    previous_month = shift_month(month, -1)
    rows = [_row(
        ORDER_DELIVERY_KEY, None, None, DELIVERY,
        amount=None if order_expenses is None else order_expenses.get(month, ZERO),
        previous=None if order_expenses is None else order_expenses.get(previous_month, ZERO),
        prev_month=previous_month, partial=partial)]
    if journal is not None:
        now = journal.get(month, {})
        before = journal.get(previous_month, {})
        for type_id in set(now) | set(before):
            amount = now[type_id].amount if type_id in now else ZERO
            previous = before[type_id].amount if type_id in before else ZERO
            if amount == 0 and previous == 0:
                continue
            rows.append(_row(
                _type_key(type_id), type_id,
                type_names.get(type_id) if type_id is not None else None, group_of(type_id),
                amount=amount, previous=previous, prev_month=previous_month, partial=partial,
                hidden=type_id in hidden.get(month, frozenset()),
                hidden_before=type_id in hidden.get(previous_month, frozenset())))
    return sorted(rows, key=_row_order)


def _utc_stamp(moment: Optional[datetime]) -> Optional[str]:
    if moment is None:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _share(part: Decimal, whole_amount: Decimal) -> Optional[float]:
    if whole_amount <= 0:
        return None
    return float((part / whole_amount).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def mapping(type_names: Mapping[int, str],
            journal: Optional[Mapping[str, Mapping[Optional[int], TypeMonth]]]) -> List[Dict[str, Any]]:
    """Every expense type the dictionary or the journal names, with the group
    it is filed in: the page's «Как считается» lists them. No amounts."""
    ids = set(type_names)
    if journal is not None:
        ids |= {t for types in journal.values() for t in types if t is not None}
    return [{"type_id": t, "name": type_names.get(t), "group": group_of(t)}
            for t in sorted(ids, key=lambda t: (ROW_GROUPS.index(group_of(t)), t))]


def assemble(inputs: Inputs) -> Dict[str, Any]:
    """The answer of `GET /api/financial/overview`."""
    window = inputs.window
    states = inputs.imports
    known = {key: states.get(table, ImportState()).known for key, table in IMPORTS.items()}
    expenses_state = states.get(ORDER_EXPENSES_TABLE, ImportState())

    journal = inputs.journal if known["journal"] else None
    order_expenses = inputs.order_expenses if expenses_state.backfilled_at is not None else None
    edits = (edit_totals(inputs.edit_lines, reversed_edit_lines(inputs.edit_lines))
             if known["stock"] else None)
    salaries = None if journal is None else {
        month: types[SALARY_TYPE_ID].amount
        for month, types in journal.items() if SALARY_TYPE_ID in types}
    hidden: Dict[str, FrozenSet[Optional[int]]] = {} if journal is None else {
        month: hidden_types(journal.get(month, {}))
        for month in (shift_month(window.months[0], -1), *window.months)}

    by_month = []
    for month in window.months:
        partial = month == window.partial_month
        previous_month = shift_month(month, -1)
        complete, reason = completeness(month, window.partial_month, salaries)
        revenue = inputs.revenue.get(month, ZERO)
        cogs_internal = inputs.cogs_internal.get(month, ZERO)
        cogs = cogs_sold(inputs.cogs_all.get(month, ZERO), cogs_internal)

        sums = None if journal is None else _group_sums(journal.get(month, {}))
        orders = None if order_expenses is None else order_expenses.get(month, ZERO)
        month_edits = None if edits is None else edits.get(month, EditTotals())
        groups: Dict[str, Optional[Decimal]] = {
            "internal": cogs_internal,
            "delivery": None if sums is None or orders is None else orders + sums["delivery"],
            "team": None if sums is None else sums["team"],
            "ads": None if sums is None else sums["ads"],
            "store": None if sums is None else sums["store"],
            "other": None if sums is None else sums["other"],
            "writeoffs": None if month_edits is None else month_edits.writeoffs_net,
        }
        expenses = _total(groups[group] for group in GROUPS)
        taxes = None if sums is None else sums[TAXES]
        investments = None if sums is None else sums[INVESTMENTS]
        remainder = (revenue - cogs - expenses
                     if complete and expenses is not None else None)
        after_taxes = (remainder - taxes - investments
                       if remainder is not None and taxes is not None and investments is not None
                       else None)

        if month_edits is not None:
            receipts = inputs.receipts.get(month, Receipts())
            arrived: Optional[Decimal] = receipts.doc + receipts.estimated + month_edits.arrivals_net
            share = _share(receipts.estimated + month_edits.arrivals_net, arrived)
        else:
            arrived, share = None, None
        on_hand = inputs.stock_value.get(month)
        on_hand_before = inputs.stock_value.get(previous_month)

        if known["bank"]:
            currencies = inputs.bank.get(month, {})
            uah = currencies.get("UAH", BankMonth())
            eur = currencies.get("EUR", BankMonth())
            bank = {
                "inflow": whole(uah.inflow), "outflow": whole(uah.outflow),
                "net": whole(uah.inflow - uah.outflow),
                "outflow_linked": whole(uah.outflow_linked),
                "outflow_unlinked": whole(uah.outflow - uah.outflow_linked),
                "eur_inflow": whole(eur.inflow), "eur_outflow": whole(eur.outflow),
            }
        else:
            bank = dict.fromkeys(("inflow", "outflow", "net", "outflow_linked",
                                  "outflow_unlinked", "eur_inflow", "eur_outflow"))

        by_month.append({
            "month": month,
            "partial": partial,
            "complete": complete,
            "incomplete_reason": reason,
            "revenue": whole(revenue),
            "cogs": whole(cogs),
            "expenses": whole(expenses),
            "groups": {group: whole(groups[group]) for group in GROUPS},
            "remainder": whole(remainder),
            "taxes": whole(taxes),
            "investments": whole(investments),
            "after_taxes": whole(after_taxes),
            "types": type_rows(month, partial=partial, journal=journal, hidden=hidden,
                               order_expenses=order_expenses, type_names=inputs.type_names),
            "stock": {
                "arrived": whole(arrived),
                "arrived_estimated_share": share,
                "sold": whole(cogs),
                "written_off": whole(None if month_edits is None else month_edits.writeoffs_net),
                "on_hand_end": whole(on_hand),
                "on_hand_change": whole(on_hand - on_hand_before
                                        if on_hand is not None and on_hand_before is not None
                                        else None),
                "paid_to_suppliers": whole(None if sums is None else sums[SUPPLIERS]),
            },
            "bank": bank,
        })

    def fresh(key: str, source_known: bool = True) -> Optional[str]:
        day = inputs.freshness.get(key)
        return day.isoformat() if day is not None and source_known else None

    return {
        "as_of": window.today.isoformat(),
        "months": list(window.months),
        "partial_month": window.partial_month,
        "groups": list(GROUPS),
        "freshness": {
            "revenue": fresh("revenue"),
            "journal": fresh("journal", known["journal"]),
            "stock": fresh("stock", known["stock"]),
            "bank": fresh("bank", known["bank"]),
        },
        "imports": {
            key: {"last_ok_at": _utc_stamp(states.get(table, ImportState()).last_ok_at),
                  "failing": states.get(table, ImportState()).failures_since_ok > 0}
            for key, table in IMPORTS.items()
        },
        "mapping": mapping(inputs.type_names, journal),
        "by_month": by_month,
    }
