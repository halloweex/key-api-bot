/**
 * An invented /financial answer, for stories and tests.
 *
 * Every figure and every name here is made up: a shop of about a million
 * hryvnia a month, its types called what any shop might call them. Nothing is
 * taken from production (this repository is public). It is built the way the
 * server builds its answer (`CONTRACT.md` of the page), so group sums,
 * expenses, the remainder and the hiding rule agree with each other:
 *
 * - 2025-12 … 2026-11 closed; 2026-12 runs (`partial_month`), to the 21st;
 * - 2026-08 has few salaries and 2026-09 none: no remainder for either;
 * - 2026-06 ends below zero;
 * - 2026-10 and 2026-12 hide two team types (one with one or two entries,
 *   and the smallest one beside it, so the first cannot be worked out);
 * - lumpy types leave amber rows behind them («₴0 · было … в …»).
 */
import type {
  FinancialImport, FinancialMappingEntry, FinancialMonth, FinancialOverviewResponse,
  FinancialTypeGroup, FinancialTypeRow,
} from '../types/api'

export const FIN_MONTHS = [
  '2025-12', '2026-01', '2026-02', '2026-03', '2026-04', '2026-05', '2026-06',
  '2026-07', '2026-08', '2026-09', '2026-10', '2026-11', '2026-12',
] as const

export const FIN_PARTIAL = '2026-12'
export const FIN_AS_OF = '2026-12-21'

type Series = readonly number[]

interface TypeSpec {
  id: number
  name: string
  group: FinancialTypeGroup
  amounts: Series
  /** Months (indexes) in which this type had one or two entries, or was
   *  hidden beside such a type. */
  hiddenIn?: readonly number[]
}

const TYPES: readonly TypeSpec[] = [
  { id: 1, name: 'Курьеры', group: 'delivery', amounts: [6200, 5800, 0, 7400, 6900, 5100, 8300, 6000, 4800, 0, 7100, 6600, 2900] },
  { id: 2, name: 'Коробки и пакеты', group: 'delivery', amounts: [9400, 7800, 8900, 10200, 11500, 9900, 8100, 9000, 10400, 1200, 9800, 11200, 4300] },
  { id: 4, name: 'Таможенные сборы', group: 'delivery', amounts: [0, 12500, 0, 0, 14000, 0, 0, 9800, 0, 0, 4200, 0, 0] },
  { id: 11, name: 'Доставка от поставщика', group: 'delivery', amounts: [3100, 0, 2700, 3300, 0, 2900, 3600, 0, 2800, 0, 0, 3400, 1200] },
  { id: 9, name: 'Оплата труда', group: 'team', amounts: [210000, 205000, 212000, 218000, 220000, 215000, 222000, 224000, 92000, 0, 228000, 230000, 0] },
  { id: 3, name: 'Премии', group: 'team', amounts: [15000, 0, 0, 18000, 0, 12000, 0, 0, 0, 0, 18000, 0, 0] },
  { id: 24, name: 'Подрядчики', group: 'team', amounts: [32000, 28500, 30000, 33500, 31000, 29000, 34000, 27000, 26000, 0, 30500, 31500, 14000], hiddenIn: [10, 12] },
  { id: 28, name: 'Тексты и фото', group: 'team', amounts: [8500, 9000, 7500, 8800, 9200, 8100, 7900, 6500, 7000, 0, 9300, 8600, 3100], hiddenIn: [10, 12] },
  { id: 18, name: 'Соцсети', group: 'ads', amounts: [54000, 48000, 51000, 62000, 66000, 58000, 45000, 52000, 40000, 6000, 63000, 71000, 32000] },
  { id: 21, name: 'Поисковая реклама', group: 'ads', amounts: [22000, 19500, 21000, 24000, 26500, 23000, 18000, 20500, 17500, 0, 25000, 27500, 11000] },
  { id: 23, name: 'Email-рассылки', group: 'ads', amounts: [4900, 4900, 4900, 4900, 4900, 4900, 5400, 5400, 5400, 0, 5400, 5400, 5400] },
  { id: 31, name: 'Торговая точка', group: 'store', amounts: [0, 0, 0, 18000, 24000, 26500, 22000, 25000, 23500, 0, 27000, 29500, 12000] },
  { id: 19, name: 'Подписки на сервисы', group: 'other', amounts: [7800, 7800, 8100, 8100, 8400, 8400, 8400, 8700, 8700, 8700, 9000, 9000, 4500] },
  { id: 13, name: 'Аренда офиса', group: 'other', amounts: [18000, 18000, 18000, 18000, 18000, 18000, 19500, 19500, 19500, 19500, 19500, 19500, 19500] },
  { id: 10, name: 'Банковские комиссии', group: 'other', amounts: [3900, 3400, 3600, 4200, 4400, 4000, 3300, 3800, 2100, 900, 4300, 4700, 2200] },
  { id: 20, name: 'Помощь фондам', group: 'other', amounts: [5000, 0, 3000, 0, 5000, 0, 0, 2000, 0, 0, 3000, 0, 0] },
  { id: 12, name: 'Налог ФЛП', group: 'taxes', amounts: [24000, 9000, 86000, 11000, 74000, 52000, 10500, 12000, 38000, 9500, 13000, 69000, 3000] },
  { id: 30, name: 'Обустройство', group: 'investments', amounts: [0, 0, 0, 0, 0, 18000, 64000, 21000, 37000, 0, 15000, 33000, 6000] },
  { id: 14, name: 'Закупка у дистрибьютора', group: 'suppliers', amounts: [41000, 22000, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] },
  { id: 15, name: 'Закупка за границей', group: 'suppliers', amounts: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 12500, 0] },
]

const REVENUE: Series = [1310000, 1185000, 1242000, 1398000, 1455000, 1367000, 1020000, 1276000, 1334000, 1189000, 1421000, 1536000, 812000]
/** Cost of goods sold, internal shipments left out. */
const COGS: Series = [655000, 598000, 627000, 701000, 735000, 690000, 591000, 650000, 668000, 602000, 709000, 772000, 405000]
const INTERNAL: Series = [21000, 18500, 24000, 26500, 30000, 22000, 41000, 19000, 23500, 17000, 25000, 28000, 9000]
const WRITEOFFS: Series = [26000, 19000, 31000, 22000, 28000, 35000, 24000, 18000, 33000, 21000, 27000, 30000, 12000]
const ORDER_DELIVERY: Series = [38000, 34500, 36000, 41000, 43500, 40000, 33000, 37000, 39500, 35000, 42000, 45500, 23000]

const INFLOW: Series = [1050000, 960000, 1010000, 1120000, 1180000, 1090000, 870000, 1000000, 1060000, 940000, 1130000, 1240000, 610000]
const OUTFLOW: Series = [1020000, 990000, 970000, 1080000, 1210000, 1050000, 940000, 980000, 1040000, 900000, 1100000, 1150000, 590000]
const LINKED_SHARE: Series = [0.31, 0.28, 0.33, 0.3, 0.29, 0.32, 0.27, 0.26, 0.12, 0.02, 0.24, 0.27, 0.18]
const EUR_OUT: Series = [0, 420, 380, 510, 0, 460, 390, 0, 440, 470, 0, 0, 0]
const EUR_IN: Series = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 250, 0, 0]

const ARRIVED: Series = [640000, 580000, 610000, 720000, 760000, 690000, 560000, 670000, 700000, 630000, 740000, 810000, 360000]
/** Receipt documents start in November; before them every arrival is an estimate. */
const ESTIMATED: Series = [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0.82, 0.64]
const ON_HAND: ReadonlyArray<number | null> = [null, 2410000, 2380000, 2445000, 2502000, 2470000, 2431000, 2486000, 2515000, 2550000, 2590000, 2601000, 2574000]

/** Why a closed month is not complete; the running one is `partial`. */
const INCOMPLETE: Readonly<Record<number, 'low_salaries' | 'no_salaries'>> = { 8: 'low_salaries', 9: 'no_salaries' }

const JOURNAL_GROUPS = ['delivery', 'team', 'ads', 'store', 'other'] as const

export const FIN_MAPPING: FinancialMappingEntry[] = TYPES.map(({ id, name, group }) => ({ type_id: id, name, group }))

const hidden = (spec: TypeSpec, i: number) => spec.hiddenIn?.includes(i) ?? false
const sum = (xs: number[]) => xs.reduce((a, b) => a + b, 0)

function typeRows(i: number, partial: boolean): FinancialTypeRow[] {
  const rows: FinancialTypeRow[] = [{
    key: 'order_delivery', type_id: null, name: null, group: 'delivery',
    amount: ORDER_DELIVERY[i], prev_amount: i > 0 ? ORDER_DELIVERY[i - 1] : ORDER_DELIVERY[i],
    hidden: false, missing: false, last_month: null, last_amount: null,
  }]
  for (const spec of TYPES) {
    const amount = spec.amounts[i]
    // The month before the window had what the first month has.
    const prev = i > 0 ? spec.amounts[i - 1] : amount
    const missing = !partial && i > 0 && amount === 0 && prev > 0
    if (amount === 0 && prev === 0 && !missing) continue
    const prevHidden = i > 0 && hidden(spec, i - 1)
    rows.push({
      key: `t${spec.id}`, type_id: spec.id, name: spec.name, group: spec.group,
      amount: hidden(spec, i) ? null : amount,
      prev_amount: prevHidden ? null : prev,
      hidden: hidden(spec, i),
      missing,
      last_month: missing ? FIN_MONTHS[i - 1] : null,
      last_amount: missing ? (prevHidden ? null : prev) : null,
    })
  }
  return rows
}

function month(i: number): FinancialMonth {
  const partial = i === FIN_MONTHS.length - 1
  const of = (group: FinancialTypeGroup) =>
    sum(TYPES.filter((t) => t.group === group).map((t) => t.amounts[i]))
  const groups = {
    internal: INTERNAL[i],
    delivery: ORDER_DELIVERY[i] + of('delivery'),
    team: of('team'),
    ads: of('ads'),
    store: of('store'),
    other: of('other'),
    writeoffs: WRITEOFFS[i],
  }
  const expenses = groups.internal + sum(JOURNAL_GROUPS.map((g) => groups[g])) + groups.writeoffs
  const reason = partial ? 'partial' : INCOMPLETE[i] ?? null
  const complete = reason === null
  const taxes = of('taxes')
  const investments = of('investments')
  const remainder = complete ? REVENUE[i] - COGS[i] - expenses : null
  const outflowLinked = Math.round(OUTFLOW[i] * LINKED_SHARE[i] / 100) * 100
  const onHand = ON_HAND[i]
  const onHandBefore = i > 0 ? ON_HAND[i - 1] : null
  return {
    month: FIN_MONTHS[i],
    partial,
    complete,
    incomplete_reason: reason,
    revenue: REVENUE[i],
    cogs: COGS[i],
    expenses,
    groups,
    remainder,
    taxes,
    investments,
    after_taxes: remainder === null ? null : remainder - taxes - investments,
    types: typeRows(i, partial),
    stock: {
      arrived: ARRIVED[i],
      arrived_estimated_share: ESTIMATED[i],
      sold: COGS[i],
      written_off: WRITEOFFS[i],
      on_hand_end: onHand,
      on_hand_change: onHand !== null && onHandBefore != null ? onHand - onHandBefore : null,
      paid_to_suppliers: of('suppliers'),
    },
    bank: {
      inflow: INFLOW[i],
      outflow: OUTFLOW[i],
      net: INFLOW[i] - OUTFLOW[i],
      outflow_linked: outflowLinked,
      outflow_unlinked: OUTFLOW[i] - outflowLinked,
      eur_inflow: EUR_IN[i],
      eur_outflow: EUR_OUT[i],
    },
  }
}

/** A read `hours` ago, as the server stamps it. */
export function hoursAgo(hours: number, now: number = Date.now()): string {
  return new Date(now - hours * 3_600_000).toISOString()
}

/** Every import fresh: read within its cadence of now. */
export function freshImports(now: number = Date.now()): Record<'journal' | 'stock' | 'bank', FinancialImport> {
  return {
    journal: { last_ok_at: hoursAgo(9, now), failing: false },
    stock: { last_ok_at: hoursAgo(8, now), failing: false },
    bank: { last_ok_at: hoursAgo(0.5, now), failing: false },
  }
}

export function financialFixture(now: number = Date.now()): FinancialOverviewResponse {
  return {
    as_of: FIN_AS_OF,
    months: [...FIN_MONTHS],
    partial_month: FIN_PARTIAL,
    groups: ['internal', 'delivery', 'team', 'ads', 'store', 'other', 'writeoffs'],
    freshness: { revenue: '2026-12-21', journal: '2026-12-18', stock: '2026-12-20', bank: '2026-12-21' },
    imports: freshImports(now),
    mapping: FIN_MAPPING,
    by_month: FIN_MONTHS.map((_, i) => month(i)),
  }
}

/** The fixture with some imports replaced: a failure, or a read gone stale. */
export function withImports(
  data: FinancialOverviewResponse, imports: Partial<FinancialOverviewResponse['imports']>,
): FinancialOverviewResponse {
  return { ...data, imports: { ...data.imports, ...imports } }
}

/** The journal failing since 18 December: December's journal figures go. */
export const JOURNAL_FAILING: Partial<FinancialOverviewResponse['imports']> = {
  journal: { last_ok_at: '2026-12-18T00:26:00Z', failing: true },
}

/** The stock not read since the night of 17 December: stale, not failing. */
export const STOCK_STALE: Partial<FinancialOverviewResponse['imports']> = {
  stock: { last_ok_at: '2026-12-17T00:56:00Z', failing: false },
}

/** The bank failing since 19 December. */
export const BANK_FAILING: Partial<FinancialOverviewResponse['imports']> = {
  bank: { last_ok_at: '2026-12-19T09:23:00Z', failing: true },
}

// ─── A fake server for the page's stories ────────────────────────────────────

/** What `/api/financial/overview` answers: the overview, a refusal, or nothing ever. */
export type FinancialAnswer =
  | { data: FinancialOverviewResponse }
  | { status: number; body: Record<string, unknown> }
  | 'hang'

let answer: FinancialAnswer | null = null
let installed = false

/**
 * `/api/financial/overview` answered from memory. Installed once per page and
 * never taken down: a story switch renders the next story before the last
 * one's cleanup runs, so each call only replaces the answer. Paths it does
 * not know go to the fetch it wrapped.
 */
export function installFinancialApi(next: FinancialAnswer): void {
  answer = next
  if (installed) return
  installed = true
  const real = window.fetch.bind(window)
  window.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input.toString(), window.location.origin)
    if (url.pathname !== '/api/financial/overview' || !answer) return real(input, init)
    if (answer === 'hang') return new Promise<Response>(() => {})
    const [status, body] = 'data' in answer ? [200, answer.data] : [answer.status, answer.body]
    return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })
  }
}
