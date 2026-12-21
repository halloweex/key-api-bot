/**
 * The /financial page's arithmetic and wording, apart from React.
 *
 * The server sends thirteen months of figures (`GET /api/financial/overview`);
 * everything here decides what the page may say about them. Three rules carry
 * the page:
 *
 * - **`null` is "not known", never zero.** A figure the server could not
 *   compute, or one an import has stopped feeding, is said as «нет данных»,
 *   and nothing that adds it up (expenses, the remainder) is said either.
 * - **An import that stopped blanks only the months it reaches.** The journal
 *   and the stock are read nightly, the bank hourly; a read that failed, or
 *   one older than `STALE_AFTER_HOURS`, leaves the months from its last good
 *   day on without figures, and the months before it as they were.
 * - **A remainder only for a complete month.** The running month and a month
 *   whose journal lacks the salaries have none, anywhere on the page.
 */
import i18n, { LANGUAGE_LOCALES, type SupportedLanguage } from '../lib/i18n'
import { plural, type T } from './plural'
import { kyivToday } from './smsDates'
import type {
  FinancialGroup,
  FinancialImport,
  FinancialImportKey,
  FinancialMappingEntry,
  FinancialMonth,
  FinancialOverviewResponse,
  FinancialTypeGroup,
  FinancialTypeRow,
} from '../types/api'

// ─── Characters ──────────────────────────────────────────────────────────────

/** A minus sign, not a hyphen. */
export const MINUS = '−'
/** What a cell says when there is no figure to say. An en dash, never an em dash. */
export const DASH = '–'
const NBSP = '\u00a0'
/** Keeps a sign on the line of the figure it belongs to. */
const WJ = '\u2060'
/** Between the parts of one line: «ноя ₴5,95 млн · неполный». */
export const SEP = ' · '

function locale(): string {
  return LANGUAGE_LOCALES[i18n.language as SupportedLanguage] || 'en-US'
}

const known = (v: number | null | undefined): v is number => typeof v === 'number' && Number.isFinite(v)

// ─── Money ───────────────────────────────────────────────────────────────────

function compact(value: number, digits: number): string {
  return new Intl.NumberFormat(locale(), {
    notation: 'compact', minimumFractionDigits: digits, maximumFractionDigits: digits,
  }).format(value)
}

/** A size of money without its sign, as few characters as stay exact enough:
 *  «920», «5,4 тыс.», «425 тыс.», «5,95 млн». */
function shortAbs(size: number): string {
  const a = Math.round(size)
  if (a < 1000) return new Intl.NumberFormat(locale()).format(a)
  if (a < 10_000) {
    const hundreds = Math.round(a / 100)
    if (hundreds < 100) return compact(hundreds * 100, 1)
  }
  if (a < 1_000_000) {
    const thousands = Math.round(a / 1000)
    if (thousands < 1000) return compact(thousands * 1000, 0)
  }
  return compact(Math.round(a / 10_000) * 10_000, 2)
}

function sign(value: number): string {
  return Math.round(value) < 0 ? MINUS + WJ : ''
}

/** Hryvnia the way the page says them: «₴5,95 млн», «₴425 тыс.», «₴920»,
 *  «−₴40 тыс.». No figure is a dash. */
export function moneyShort(value: number | null | undefined): string {
  if (!known(value)) return DASH
  return `${sign(value)}₴${shortAbs(Math.abs(value))}`
}

/** The whole figure, «₴5 952 288», for a tile wide enough to hold it. */
export function moneyFull(value: number | null | undefined): string {
  if (!known(value)) return DASH
  return `${sign(value)}₴${new Intl.NumberFormat(locale()).format(Math.abs(Math.round(value)))}`
}

/** A change, its sign always said: «+₴12 тыс.», «−₴40 тыс.». */
export function moneySigned(value: number | null | undefined): string {
  if (!known(value)) return DASH
  return Math.round(value) > 0 ? `+${WJ}${moneyShort(value)}` : moneyShort(value)
}

/** Whole euros, never converted: «€880». */
export function euro(value: number | null | undefined): string {
  if (!known(value)) return DASH
  return `${sign(value)}€${new Intl.NumberFormat(locale()).format(Math.abs(Math.round(value)))}`
}

/** A ratio as a percent: one decimal under 10 %, whole above — «5,4 %», «55 %». */
export function percent(ratio: number | null | undefined): string {
  if (!known(ratio)) return DASH
  const digits = Math.abs(ratio) * 100 < 9.95 ? 1 : 0
  return new Intl.NumberFormat(locale(), {
    style: 'percent', minimumFractionDigits: digits, maximumFractionDigits: digits,
  }).format(ratio).replace('-', MINUS)
}

/** `part` as a percent of `whole`; a dash when there is nothing to divide by. */
export function percentOf(part: number | null | undefined, whole: number | null | undefined): string {
  if (!known(part) || !known(whole) || whole === 0) return DASH
  return percent(part / whole)
}

// ─── Months and days ─────────────────────────────────────────────────────────

const MONTH = /^(\d{4})-(0[1-9]|1[0-2])$/

function monthParts(month: string): { year: number; month: number } | null {
  const m = MONTH.exec(month)
  return m ? { year: Number(m[1]), month: Number(m[2]) } : null
}

/** «ноя», «гру», "Nov": a key of twelve, because Intl's own short forms are
 *  «нояб.» and «лист.». */
export function monthShort(month: string, t: T): string {
  const p = monthParts(month)
  if (!p) return month
  return t('financial.monthNames').split('|')[p.month - 1] ?? month
}

/** A month in the page's list, the year said where it would otherwise be
 *  guessed: the first month when it lies in another year than the running
 *  one, and every December before the running year — the chip after which
 *  the year turns. */
export function needsYear(months: readonly string[], index: number, current: string): boolean {
  const p = monthParts(months[index] ?? '')
  const c = monthParts(current)
  if (!p || !c) return false
  return (index === 0 && p.year !== c.year) || (p.month === 12 && p.year < c.year)
}

/** «ноя», «дек 2025». */
export function monthLabel(months: readonly string[], index: number, current: string, t: T): string {
  const month = months[index] ?? ''
  const short = monthShort(month, t)
  return needsYear(months, index, current) ? `${short}${NBSP}${month.slice(0, 4)}` : short
}

/** Any month by itself, in or out of the window: «окт», «окт 2025» when its
 *  year is not the running month's. */
export function monthAnywhere(months: readonly string[], month: string, current: string, t: T): string {
  const at = months.indexOf(month)
  if (at >= 0) return monthLabel(months, at, current, t)
  const short = monthShort(month, t)
  return month.slice(0, 4) === current.slice(0, 4) ? short : `${short}${NBSP}${month.slice(0, 4)}`
}

/** «20.12». */
export function dayMonth(iso: string): string {
  return `${iso.slice(8, 10)}.${iso.slice(5, 7)}`
}

/** The last day of `YYYY-MM`. */
export function lastDayOf(month: string): string {
  const p = monthParts(month)
  if (!p) return `${month}-31`
  const day = new Date(Date.UTC(p.year, p.month, 0)).getUTCDate()
  return `${month}-${String(day).padStart(2, '0')}`
}

/** The day before `iso`. */
export function dayBefore(iso: string): string {
  const [y, m, d] = iso.split('-').map(Number)
  const at = new Date(Date.UTC(y, m - 1, d - 1))
  return at.toISOString().slice(0, 10)
}

/** The month the page opens on: the last closed one, the month before the
 *  running month. */
export function defaultMonth(months: readonly string[], partial: string): string | null {
  const at = months.indexOf(partial)
  if (at > 0) return months[at - 1]
  if (at === 0) return months[0]
  return months.length ? months[months.length - 1] : null
}

// ─── The month in the address: #m=YYYY-MM ────────────────────────────────────
//
// Inside the Telegram Mini App the hash also carries Telegram's launch
// parameters (`#tgWebAppData=…`), so the month is one `name=value` part of it,
// read wherever it stands and written back beside the others.

const HASH_PART = /^m=(\d{4}-(?:0[1-9]|1[0-2]))$/

/** The month a location hash names, or null: `#m=2026-11` → `2026-11`. */
export function monthFromHash(hash: string): string | null {
  for (const part of hash.replace(/^#/, '').split(/[?&]/)) {
    const m = HASH_PART.exec(part)
    if (m) return m[1]
  }
  return null
}

/** `hash` naming `month`, every other part kept. */
export function hashWithMonth(hash: string, month: string): string {
  const others = hash.replace(/^#/, '').split(/[?&]/).filter((p) => p && !p.startsWith('m='))
  return `#${[`m=${month}`, ...others].join('&')}`
}

/** The month to show: the one the address names if the window holds it,
 *  else the default. */
export function initialMonth(months: readonly string[], partial: string, hash: string): string | null {
  const named = monthFromHash(hash)
  return named && months.includes(named) ? named : defaultMonth(months, partial)
}

// ─── Imports: failing, or stale ──────────────────────────────────────────────

/** The journal and the stock are read every night, the bank every hour: a
 *  read older than this has missed more than one turn. */
export const STALE_AFTER_HOURS: Record<FinancialImportKey, number> = {
  journal: 30,
  stock: 30,
  bank: 3,
}

export interface ImportHealth {
  /** The import failed or has not succeeded for longer than its cadence. */
  broken: boolean
  /** The Kyiv day of the last good read, from which nothing is known; null
   *  when no read ever succeeded (then nothing is known at all). */
  since: string | null
}

export const HEALTHY: ImportHealth = { broken: false, since: null }

export function importHealth(
  key: FinancialImportKey, imp: FinancialImport | null | undefined, now: number,
): ImportHealth {
  if (!imp) return HEALTHY
  const at = imp.last_ok_at ? Date.parse(imp.last_ok_at) : NaN
  if (!Number.isFinite(at)) return { broken: true, since: null }
  const stale = (now - at) / 3_600_000 > STALE_AFTER_HOURS[key]
  if (!imp.failing && !stale) return HEALTHY
  return { broken: true, since: kyivToday(new Date(at)) }
}

/** Whether a broken import reaches `month`: the month ends on or after its
 *  last good day. */
export function reaches(health: ImportHealth, month: string): boolean {
  if (!health.broken) return false
  return health.since === null || lastDayOf(month) >= health.since
}

// ─── One month's figures, as the page may state them ─────────────────────────

export type Source = 'revenue' | 'cogs' | 'journal' | 'stock'

/** A figure the month lacks, and since when if an import stopped. */
export interface Lack {
  source: Source
  since: string | null
}

export type Why = 'partial' | 'no_salaries' | 'low_salaries' | 'nodata'

export type Completeness = { ok: true } | { ok: false; why: Why }

/** The five groups fed by the journal; `internal` is cost of goods, `writeoffs` the stock's. */
export const JOURNAL_GROUPS: readonly FinancialGroup[] = ['delivery', 'team', 'ads', 'store', 'other']

export const GROUP_ORDER: readonly FinancialGroup[] = [
  'internal', 'delivery', 'team', 'ads', 'store', 'other', 'writeoffs',
]

export interface MonthFigures {
  month: string
  partial: boolean
  /** Masked where a broken import reaches the month. */
  journalHit: boolean
  stockHit: boolean
  bankHit: boolean
  lacks: Lack[]
  completeness: Completeness
  revenue: number | null
  cogs: number | null
  groups: Record<FinancialGroup, number | null>
  expenses: number | null
  remainder: number | null
  taxes: number | null
  investments: number | null
  afterTaxes: number | null
  /** The server's row, for what is not masked here (types, stock, bank). */
  raw: FinancialMonth | null
}

export type Health = Record<FinancialImportKey, ImportHealth>

const NO_GROUPS: Record<FinancialGroup, number | null> = {
  internal: null, delivery: null, team: null, ads: null, store: null, other: null, writeoffs: null,
}

export function monthFigures(
  month: string, row: FinancialMonth | null, partial: boolean, health: Health,
): MonthFigures {
  const journalHit = reaches(health.journal, month)
  const stockHit = reaches(health.stock, month)
  const bankHit = reaches(health.bank, month)
  const g = row?.groups ?? NO_GROUPS
  const groups: Record<FinancialGroup, number | null> = {
    internal: g.internal ?? null,
    delivery: journalHit ? null : g.delivery ?? null,
    team: journalHit ? null : g.team ?? null,
    ads: journalHit ? null : g.ads ?? null,
    store: journalHit ? null : g.store ?? null,
    other: journalHit ? null : g.other ?? null,
    writeoffs: stockHit ? null : g.writeoffs ?? null,
  }
  const revenue = row?.revenue ?? null
  const cogs = row?.cogs ?? null

  const lacks: Lack[] = []
  if (!known(revenue)) lacks.push({ source: 'revenue', since: null })
  if (!known(cogs) || !known(groups.internal)) lacks.push({ source: 'cogs', since: null })
  if (journalHit) lacks.push({ source: 'journal', since: health.journal.since })
  else if (JOURNAL_GROUPS.some((k) => !known(groups[k]))) lacks.push({ source: 'journal', since: null })
  if (stockHit) lacks.push({ source: 'stock', since: health.stock.since })
  else if (!known(groups.writeoffs)) lacks.push({ source: 'stock', since: null })

  // A sum of figures one of which is unknown is unknown too.
  const expenses = GROUP_ORDER.every((k) => known(groups[k])) && known(row?.expenses)
    ? row!.expenses
    : null
  const taxes = journalHit ? null : row?.taxes ?? null
  const investments = journalHit ? null : row?.investments ?? null

  let completeness: Completeness
  if (lacks.length) completeness = { ok: false, why: 'nodata' }
  else if (partial || row?.partial) completeness = { ok: false, why: 'partial' }
  else if (!row?.complete) completeness = { ok: false, why: row?.incomplete_reason ?? 'nodata' }
  else if (!known(row.remainder)) completeness = { ok: false, why: 'nodata' }
  else completeness = { ok: true }

  const remainder = completeness.ok ? row!.remainder : null
  const afterTaxes = completeness.ok ? row!.after_taxes ?? null : null

  return {
    month, partial, journalHit, stockHit, bankHit, lacks, completeness,
    revenue, cogs, groups, expenses, remainder, taxes, investments, afterTaxes,
    raw: row,
  }
}

// ─── The whole response, ready for the blocks ─────────────────────────────────

export interface FinancialView {
  data: FinancialOverviewResponse
  months: string[]
  /** Index of the running month in `months`. */
  partialIndex: number
  health: Health
  figures: MonthFigures[]
  /** The group order the server sent, the page's own where it sent none. */
  groups: FinancialGroup[]
}

export function financialView(data: FinancialOverviewResponse, now: number): FinancialView {
  const health: Health = {
    journal: importHealth('journal', data.imports?.journal, now),
    stock: importHealth('stock', data.imports?.stock, now),
    bank: importHealth('bank', data.imports?.bank, now),
  }
  const byMonth = new Map(data.by_month.map((m) => [m.month, m]))
  const months = [...data.months]
  const partialIndex = months.indexOf(data.partial_month)
  const figures = months.map((month, i) =>
    monthFigures(month, byMonth.get(month) ?? null, i === partialIndex, health))
  const groups = data.groups?.length
    ? data.groups.filter((g) => GROUP_ORDER.includes(g))
    : [...GROUP_ORDER]
  return { data, months, partialIndex, health, figures, groups }
}

/** The month a figure of month `index` is set beside: the one before it, and
 *  none for the running month or the first of the window. */
export function comparisonIndex(view: Pick<FinancialView, 'partialIndex'>, index: number): number | null {
  if (index === view.partialIndex) return null
  return index > 0 ? index - 1 : null
}

// ─── Words ───────────────────────────────────────────────────────────────────

/** «нет данных», «нет данных с 18.12». */
export function noDataText(since: string | null | undefined, t: T): string {
  return since ? t('financial.noDataSince', { date: dayMonth(since) }) : t('financial.noData')
}

/** The amber line over the tiles, or null for a complete month. */
export function monthNote(fig: MonthFigures, journalTo: string | null, t: T): string | null {
  const c = fig.completeness
  if (c.ok) return null
  if (c.why === 'partial') {
    return journalTo ? t('financial.note.partial', { date: dayMonth(journalTo) }) : t('financial.why.partial')
  }
  if (c.why === 'nodata') {
    if (fig.lacks.length === 1) {
      const l = fig.lacks[0]
      return `${t(`financial.source.${l.source}`)}: ${noDataText(l.since, t)}`
    }
    const sources = fig.lacks.map((l) => t(`financial.source.${l.source}`).toLocaleLowerCase(locale()))
    return t('financial.note.many', { sources: sources.join(', ') })
  }
  return t(`financial.note.${c.why}`)
}

/** Whether a month should carry «· неполный» beside a figure from the journal:
 *  incomplete, but not for want of data (that month says «нет данных»). */
export function isIncomplete(fig: MonthFigures | null | undefined): boolean {
  return !!fig && !fig.completeness.ok && fig.completeness.why !== 'nodata'
}

/** A figure beside the month before: «ноя ₴5,95 млн», «ноя ₴1,39 млн · неполный». */
export function comparisonText(
  monthText: string, value: number | null, format: (v: number) => string, incomplete: boolean, t: T,
): string {
  const figure = known(value) ? format(value) : t('financial.noData')
  return `${monthText}${NBSP}${figure}${incomplete ? SEP + t('financial.incomplete') : ''}`
}

/** The first figure the month lacks among `sources`. */
export function lackOf(fig: MonthFigures, sources: readonly Source[]): Lack | null {
  return fig.lacks.find((l) => sources.includes(l.source)) ?? null
}

/** What a block's corner says: how far its import reaches («по 20.12», in the
 *  running month), or that it stopped («данные по 17.12», amber) in a month it
 *  does not blank. Nothing for a closed month of a healthy import. */
export function blockAside(
  health: ImportHealth, hit: boolean, partial: boolean, freshness: string | null, t: T,
): { text: string; warn: boolean } | null {
  if (health.broken) {
    if (hit) return null
    const to = freshness ?? (health.since ? dayBefore(health.since) : null)
    return to ? { text: t('financial.dataTo', { date: dayMonth(to) }), warn: true } : null
  }
  if (partial && freshness) return { text: t('financial.to', { date: dayMonth(freshness) }), warn: false }
  return null
}

// ─── The bridge: from revenue to the remainder and on ────────────────────────

export type BridgeKind = 'total' | 'cost' | 'result'

export interface BridgeRow {
  key: string
  kind: BridgeKind
  value: number | null
}

export interface BridgeBar {
  /** Percent of the track, from its left edge. */
  left: number
  width: number
  negative: boolean
}

export interface BridgeGeometry {
  bars: Array<BridgeBar | null>
  /** Where zero sits on the track, when the track reaches below it. */
  zero: number | null
}

/**
 * Where each row's bar lies. A complete month flows: a cost hangs from what is
 * left before it and ends where what is left after it begins, and a result
 * starts again from zero. An incomplete month only lays every known figure
 * from zero — no result, and no position that would hint at one.
 */
export function bridgeGeometry(rows: readonly BridgeRow[], flowing: boolean): BridgeGeometry {
  let run = 0
  const spans: Array<[number, number] | null> = rows.map((r) => {
    if (!known(r.value)) return null
    if (r.kind === 'total') { run = r.value; return [0, r.value] }
    if (!flowing) return r.kind === 'result' ? null : [0, r.value]
    if (r.kind === 'cost') { const from = run; run -= r.value; return [run, from] }
    run = r.value
    return [0, r.value]
  })
  let lo = 0
  let hi = 0
  for (const s of spans) {
    if (!s) continue
    lo = Math.min(lo, s[0], s[1])
    hi = Math.max(hi, s[0], s[1])
  }
  const span = hi - lo || 1
  const at = (v: number) => ((v - lo) / span) * 100
  return {
    bars: spans.map((s, i) => s && {
      left: at(Math.min(s[0], s[1])),
      width: Math.abs(at(s[1]) - at(s[0])),
      negative: rows[i].kind === 'result' && (rows[i].value as number) < 0,
    }),
    zero: lo < 0 ? at(0) : null,
  }
}

/** The bridge's rows for a month, in their fixed order. */
export function bridgeRows(fig: MonthFigures, groups: readonly FinancialGroup[]): BridgeRow[] {
  return [
    { key: 'revenue', kind: 'total', value: fig.revenue },
    { key: 'cogs', kind: 'cost', value: fig.cogs },
    ...groups.map((g): BridgeRow => ({ key: g, kind: 'cost', value: fig.groups[g] })),
    { key: 'remainder', kind: 'result', value: fig.remainder },
    { key: 'taxes', kind: 'cost', value: fig.taxes },
    { key: 'investments', kind: 'cost', value: fig.investments },
    { key: 'afterTaxes', kind: 'result', value: fig.afterTaxes },
  ]
}

// ─── The groups table: a group's types ────────────────────────────────────────

export interface TypeLine {
  key: string
  name: string
  amount: number | null
  prev: number | null
  /** For an amber row: the month it last had something (null: the month
   *  before) and what, null when that figure is hidden — «было в окт». */
  wasMonth: string | null
  was: number | null
}

export interface GroupTypes {
  /** Nothing this month where the month before had something: amber, always shown. */
  gaps: TypeLine[]
  /** Shown by name when the group is opened. */
  named: TypeLine[]
  /** Hidden (one or two entries): said only as «ещё N статей · в сумме группы». */
  folded: number
}

function typeName(row: FinancialTypeRow, t: T): string {
  if (row.key === 'order_delivery') return t('financial.groups.orderDelivery')
  return row.name ?? (row.type_id != null ? `#${row.type_id}` : row.key)
}

const byName = (a: TypeLine, b: TypeLine) => a.name.localeCompare(b.name, locale())

/**
 * A group's types for one month. With a comparison column a type is named
 * only when both its figures can be shown; one hidden in either month is
 * folded into «ещё N статей». Without one (the running month) a type with
 * nothing this month is not listed.
 */
export function groupTypes(
  types: readonly FinancialTypeRow[], group: FinancialTypeGroup, compared: boolean, t: T,
): GroupTypes {
  const gaps: TypeLine[] = []
  const named: TypeLine[] = []
  let folded = 0
  for (const row of types) {
    if (row.group !== group) continue
    const line: TypeLine = {
      key: row.key,
      name: typeName(row, t),
      amount: row.amount,
      prev: row.prev_amount,
      wasMonth: row.last_month,
      was: row.last_month ? row.last_amount : row.prev_amount,
    }
    if (row.missing) { gaps.push(line); continue }
    if (compared ? row.amount === 0 && row.prev_amount === 0 : row.amount === 0) continue
    if (row.hidden || row.amount === null || (compared && row.prev_amount === null)) { folded += 1; continue }
    named.push(line)
  }
  // The amber rows: those that can say what they had first, the most first.
  gaps.sort((a, b) =>
    Number(a.was === null) - Number(b.was === null)
    || (b.was ?? 0) - (a.was ?? 0)
    || byName(a, b))
  named.sort((a, b) => (b.amount ?? 0) - (a.amount ?? 0) || (b.prev ?? 0) - (a.prev ?? 0) || byName(a, b))
  return { gaps, named, folded }
}

/** How many types a group holds, by the mapping; the orders' own delivery is
 *  one of the delivery group's. */
export function groupMembers(mapping: readonly FinancialMappingEntry[], group: FinancialGroup): number {
  return mapping.filter((m) => m.group === group).length + (group === 'delivery' ? 1 : 0)
}

/** «ещё 3 статьи». */
export function moreTypesText(count: number, t: T): string {
  return t('financial.groups.more', { count, word: plural(t, 'financial.groups.typeWord', count) })
}

/** An amber row: «₴0 · было ₴5,7 тыс. в окт», «₴0 · было в окт» when that
 *  month's figure is hidden. */
export function gapText(monthText: string, was: number | null, incomplete: boolean, t: T): string {
  const said = known(was)
    ? t('financial.groups.wasIn', { value: moneyShort(was), month: monthText })
    : t('financial.groups.wasInHidden', { month: monthText })
  return `${moneyShort(0)}${SEP}${said}${incomplete ? SEP + t('financial.incomplete') : ''}`
}

// ─── Charts ──────────────────────────────────────────────────────────────────

/** An axis from the data, in steps of 1, 2 or 5: never a fixed ceiling a
 *  big month would cross. */
export function niceScale(lo: number, hi: number, target = 3): { lo: number; hi: number; ticks: number[] } {
  let top = Math.max(hi, 0)
  const bottom = Math.min(lo, 0)
  if (!(top > bottom)) top = bottom + 100_000
  const raw = (top - bottom) / target
  const mag = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 5, 10].map((m) => m * mag).find((v) => (top - bottom) / v <= target) ?? 10 * mag
  const hiTick = Math.ceil(top / step) * step
  const loTick = bottom < 0 ? Math.floor(bottom / step) * step : 0
  const ticks: number[] = []
  for (let v = loTick; v <= hiTick + step / 2; v += step) ticks.push(Math.round(v))
  return { lo: loTick, hi: hiTick, ticks }
}

/** One unit for the whole axis: millions from a million up («0,5 млн»),
 *  thousands below. */
export function axisTick(value: number, ticks: readonly number[], t: T): string {
  if (value === 0) return '0'
  const big = Math.max(...ticks.map(Math.abs)) >= 1_000_000
  const s = value < 0 ? MINUS : ''
  const a = Math.abs(value)
  const nf = (v: number, digits: number) =>
    new Intl.NumberFormat(locale(), { maximumFractionDigits: digits }).format(v)
  if (big) return `${s}${nf(a / 1_000_000, 1)}${NBSP}${t('financial.unit.million')}`
  if (a >= 1000) return `${s}${nf(a / 1000, 0)}${NBSP}${t('financial.unit.thousand')}`
  return `${s}${nf(a, 0)}`
}

/** Which months the axis names: every third, and the one selected, with no
 *  label crowding the selected one. */
export function axisMonths(count: number, selected: number): number[] {
  const every = [0, 3, 6, 9, 12, 15, 18, 21, 24].filter((j) => j < count && (j === selected || Math.abs(j - selected) > 1))
  return [...new Set([...every, selected])].sort((a, b) => a - b)
}

// ─── «Как считается» ─────────────────────────────────────────────────────────

/** The names of each group's types, in the order the server listed them; a
 *  type the dictionary does not name is its id. */
export function namesByGroup(mapping: readonly FinancialMappingEntry[]): Partial<Record<FinancialTypeGroup, string[]>> {
  const out: Partial<Record<FinancialTypeGroup, string[]>> = {}
  for (const m of mapping) (out[m.group] ??= []).push(m.name ?? `#${m.type_id}`)
  return out
}

/** How far the running month goes, «по 21»: the last day revenue holds. */
export function throughText(view: Pick<FinancialView, 'data'>, t: T): string {
  const day = view.data.freshness?.revenue ?? view.data.as_of
  return t('financial.through', { day: Number(day.slice(8, 10)) })
}

/** A month as a row or a readout names it: «ноя», «дек 2025», «дек · по 21». */
export function monthTitle(view: Pick<FinancialView, 'data' | 'months' | 'partialIndex'>, index: number, t: T): string {
  const label = monthLabel(view.months, index, view.data.partial_month, t)
  return index === view.partialIndex ? `${label}${SEP}${throughText(view, t)}` : label
}

/** The index a Recharts mouse state points at, if any. */
export function pointedAt(state: { activeTooltipIndex?: unknown } | null | undefined): number | null {
  const raw = state?.activeTooltipIndex
  if (raw === null || raw === undefined || raw === '') return null
  const i = Number(raw)
  return Number.isInteger(i) && i >= 0 ? i : null
}
