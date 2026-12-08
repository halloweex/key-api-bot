/**
 * «Дозаказ» on the page: which products a view lists, in what order, and the
 * CSV of them. Every verdict is the server's (`core/restock.py`); this only
 * picks and sorts what it said.
 */
import type { TFunction } from 'i18next'
import type { AssortmentMatrixResponse, PurchaseStopIn, RestockItem, RestockStatus } from '../types/api'
import { toCsv } from './stockMargin'

/** What to reorder: nothing left, gone before the batch, time to order, long gone. */
export const REORDER: readonly RestockStatus[] = ['out', 'urgent', 'soon', 'long_out']
/** The tiles' order. */
export const STATUSES: readonly RestockStatus[] = ['out', 'urgent', 'soon', 'long_out', 'ok']

// ─── The matrix layer ────────────────────────────────────────────────────────
//
// The assortment matrices (profit core, traffic) are decided elsewhere; the
// page joins them by product id. Until they are served the page has no
// matrix and lists all goods.

export type MatrixRole = 'profit_core' | 'traffic'

export interface RestockMatrixMember {
  roles: MatrixRole[]
  /** The matrix rule's own figures, worded apart from the columns'. */
  retailGpMonth?: number | null
  /** Months with retail sales (the profit core)… */
  coreMonths?: number | null
  /** …of the window's months it was in the catalogue, which the rule judges
   *  it by; `RestockMatrix.monthsOf` when the answer does not say. */
  coreMonthsOf?: number | null
  newCustomers?: number | null
  /** Share of all the shop's new customers who came with it, 0..1. */
  newShare?: number | null
  /** Months it brought new customers, of `monthsOf` (traffic). */
  newMonths?: number | null
}

/** The matrices by product id. The page counts each one by the products it
 *  lists, so a chip's number is always the rows it opens. */
export interface RestockMatrix {
  members: Record<number, RestockMatrixMember>
  /** How many months the rule looks back over. */
  monthsOf?: number
  /** Those months, `to` inclusive: the page says them beside the rule's figures. */
  window?: { from: string; to: string }
}

export const MATRIX_ROLES: readonly MatrixRole[] = ['profit_core', 'traffic']

/** The endpoint's answer as the list reads it, keyed by product id; nothing
 *  when it names no product of a role the page knows. */
export function toRestockMatrix(answer: AssortmentMatrixResponse): RestockMatrix | undefined {
  const members: Record<number, RestockMatrixMember> = {}
  for (const m of answer.members) {
    const roles = m.roles.filter((r): r is MatrixRole => MATRIX_ROLES.includes(r))
    if (roles.length === 0) continue
    members[m.productId] = {
      roles,
      retailGpMonth: m.retailGpMonth,
      coreMonths: m.coreMonths,
      coreMonthsOf: m.coreMonthsOf,
      newCustomers: m.newCustomers,
      newShare: m.newShare,
      newMonths: m.newMonths,
    }
  }
  if (Object.keys(members).length === 0) return undefined
  return { members, monthsOf: answer.monthsOf, window: answer.window }
}

/** How many of the listed products each matrix holds. */
export function matrixCounts(items: readonly RestockItem[], matrix?: RestockMatrix): Record<MatrixRole, number> {
  const counts: Record<MatrixRole, number> = { profit_core: 0, traffic: 0 }
  if (!matrix) return counts
  for (const i of items) {
    for (const role of matrix.members[i.id]?.roles ?? []) counts[role] += 1
  }
  return counts
}

// ─── «Больше не закупаем» ────────────────────────────────────────────────────

/** Purchased goods, and the goods marked «больше не закупаем». The page keeps
 *  the second out of the tiles, the order, the matrices' counts and the CSV,
 *  and lists them in a fold of their own. */
export function splitStopped(items: readonly RestockItem[]): { active: RestockItem[]; stopped: RestockItem[] } {
  const active: RestockItem[] = []
  const stopped: RestockItem[] = []
  for (const i of items) (i.stop ? stopped : active).push(i)
  return { active, stopped }
}

/** What «Больше не закупаем» sends: the whole brand when asked and the
 *  product has one, else the product alone. */
export function stopRequest(item: RestockItem, wholeBrand: boolean): PurchaseStopIn {
  const brand = item.brand?.trim()
  return wholeBrand && brand ? { brand } : { productId: item.id }
}

export type RestockScope = 'all' | MatrixRole
/** Everything, what to reorder, or one tile's status. */
export type RestockFilter = 'all' | 'reorder' | RestockStatus

/** Whether a product belongs to the scope. A matrix lists every member;
 *  among all goods a long-gone product shows only when the server found it a
 *  steady earner while it sold (`longOutShown`). */
export function inScope(item: RestockItem, scope: RestockScope, matrix?: RestockMatrix): boolean {
  if (scope === 'all') return item.status !== 'long_out' || item.longOutShown
  return matrix?.members[item.id]?.roles.includes(scope) ?? false
}

export function picked(item: RestockItem, filter: RestockFilter): boolean {
  if (filter === 'all') return true
  if (filter === 'reorder') return REORDER.includes(item.status)
  return item.status === filter
}

// ─── Order ───────────────────────────────────────────────────────────────────

export type RestockSortKey =
  | 'name' | 'cover' | 'qty' | 'gp' | 'margin' | 'rev' | 'units' | 'available' | 'newc'
export type RestockSortDir = 'asc' | 'desc'

/** The direction a column sorts first: names and days from the smallest. */
export const firstDir = (key: RestockSortKey): RestockSortDir =>
  key === 'name' || key === 'cover' ? 'asc' : 'desc'

export const marginOf = (item: RestockItem): number | null =>
  item.gpMonth != null && item.revMonth ? item.gpMonth / item.revMonth : null

/** Days for the order by cover: nothing left first, no pace last. */
export function coverOrder(item: RestockItem): number {
  if (item.status === 'out' || item.status === 'long_out') return 0
  return item.coverDays ?? Number.POSITIVE_INFINITY
}

export function sortValue(
  item: RestockItem, key: RestockSortKey, matrix?: RestockMatrix,
): number | string | null {
  switch (key) {
    case 'name': return shortName(item.name, item.brand).toLocaleLowerCase()
    case 'cover': return coverOrder(item)
    case 'qty': return item.orderQty || null
    case 'gp': return item.gpMonth
    case 'margin': return marginOf(item)
    case 'rev': return item.revMonth
    case 'units': return item.unitsMonth
    case 'available': return item.available
    case 'newc': return matrix?.members[item.id]?.newCustomers ?? null
  }
}

/** The money a row is ranked by: profit for whoever sees it, else revenue. */
export const moneyOf = (item: RestockItem, showsProfit: boolean): number | null =>
  showsProfit ? item.gpMonth : item.revMonth

/** Sorted by one column; a figure nobody has goes last either way, and a tie
 *  falls back on the money, then the id, so the order never wobbles. */
export function sortItems(
  items: readonly RestockItem[], key: RestockSortKey, dir: RestockSortDir,
  showsProfit: boolean, matrix?: RestockMatrix,
): RestockItem[] {
  const sign = dir === 'asc' ? 1 : -1
  return [...items].sort((a, b) => {
    const va = sortValue(a, key, matrix)
    const vb = sortValue(b, key, matrix)
    if ((va == null) !== (vb == null)) return va == null ? 1 : -1
    if (va != null && vb != null && va !== vb) {
      if (typeof va === 'string' && typeof vb === 'string') return sign * va.localeCompare(vb)
      return sign * ((va as number) < (vb as number) ? -1 : 1)
    }
    const ma = moneyOf(a, showsProfit) ?? -1
    const mb = moneyOf(b, showsProfit) ?? -1
    return mb !== ma ? mb - ma : a.id - b.id
  })
}

// ─── Names ───────────────────────────────────────────────────────────────────

const CYRILLIC_WORD = /^[А-ЯЁІЇЄҐа-яёіїєґ'’ʼ-]+[,.:]?$/

/**
 * KeyCRM names run to 155 characters: the product, then its description in
 * Ukrainian. Keeps the product: the part before a spaced dash, or before the
 * first word written wholly in Cyrillic (a Latin word with one Cyrillic letter
 * typed into it is still the product) — when at least two words beside the
 * brand are left. Otherwise the whole name.
 */
export function shortName(name: string | null, brand: string | null): string {
  const s = (name ?? '').trim()
  const lower = (brand ?? '').toLocaleLowerCase()
  const words = (head: string) => {
    const rest = lower && head.toLocaleLowerCase().startsWith(lower) ? head.slice(lower.length) : head
    return rest.split(/\s+/).filter(Boolean).length
  }
  const dash = s.search(/\s[-–—]\s/)
  if (dash > 0) {
    const head = s.slice(0, dash).trim()
    if (words(head) >= 2) return head
  }
  const parts = s.split(/\s+/)
  const cut = parts.findIndex((w, i) => i > 0 && CYRILLIC_WORD.test(w))
  if (cut > 0) {
    const head = parts.slice(0, cut).join(' ')
    if (words(head) >= 2) return head
  }
  return s
}

// ─── CSV ─────────────────────────────────────────────────────────────────────

/** The rows on screen as a CSV, headed in the reader's language. Money is
 *  hryvnia a month, the margin a percent number; profit only for whoever may
 *  see it. An empty cell is "no data". */
export function restockCsv(rows: readonly RestockItem[], t: TFunction, showsProfit: boolean): string {
  const round = (v: number | null) => (v == null ? null : Math.round(v))
  const head = [
    t('restock.col.name'), t('restock.csv.brand'), t('restock.csv.status'), t('restock.csv.coverDays'),
    t('restock.col.qty'), t('restock.col.available'), t('restock.csv.unitsMonth'), t('restock.csv.revMonth'),
    ...(showsProfit ? [t('restock.csv.gpMonth'), `${t('restock.col.margin')}, %`] : []),
    t('restock.csv.lastPaid'), t('restock.csv.outDays90'),
  ]
  const body = rows.map((i) => {
    const m = marginOf(i)
    return [
      i.name, i.brand, t(`restock.status.${i.status}`),
      i.coverDays == null ? null : Math.floor(i.coverDays),
      i.orderQty, i.available, round(i.unitsMonth), round(i.revMonth),
      ...(showsProfit ? [round(i.gpMonth), m == null ? null : Math.round(m * 1000) / 10] : []),
      i.lastPaid, i.outDays90,
    ]
  })
  return toCsv([head, ...body])
}
