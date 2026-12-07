import { memo, useMemo, useState, type MouseEvent } from 'react'
import { useTranslation } from 'react-i18next'
import { Ban, Sun } from 'lucide-react'
import { Button } from './Button'
import { ChartContainer } from './ChartContainer'
import { DataTable, SortableTh, Td, Tr } from './DataTable'
import { FilterChip } from './FilterChip'
import { HelpSheet } from './HelpSheet'
import { Select } from './Select'
import { TileGrid } from './TileGrid'
import { useIsPhone } from '../hooks/useMediaQuery'
import { formatNumber } from '../utils/formatters'
import { plural, type T } from '../utils/plural'
import { formatSpan } from '../utils/smsDates'
import {
  MATRIX_ROLES, REORDER, STATUSES, firstDir, inScope, marginOf, matrixCounts, moneyOf, picked, shortName, sortItems,
  splitStopped, type RestockFilter, type RestockMatrix, type RestockScope, type RestockSortDir, type RestockSortKey,
} from '../utils/restock'
import { dayMonthYear, money, moneyShort, percent, units } from '../utils/stockMargin'
import type { RestockItem, RestockResponse, RestockStatus } from '../types/api'

// ─── RestockList ─────────────────────────────────────────────────────────────
//
// «Дозаказ»: how long each product's stock lasts, how many to order and the
// money at stake, as the owner approved the mockup (2026-12-07). Five tiles
// count the statuses and filter the list, a tile pressed again lets go; «Все |
// Дозаказать» above the list is the other filter. A wide screen gets a table
// whose product column stays put and whose headers sort; a phone gets two
// lines a product — the name and how many to order; how long it lasts and the
// figure the list is sorted by — and a tap opens the rest under the row. Every
// verdict is the server's (core/restock.py); this picks, sorts and says them.
//
// With a matrix (the assortment's profit core and traffic products, joined by
// product id), chips above the tiles narrow everything to one of them, and a
// matrix lists every member. Without one the page lists all goods, the
// sunscreen in a fold of its own.
//
// Goods marked «больше не закупаем» are in none of it — not the tiles, the
// order, the chips' counts or the CSV — and wait in a fold of their own at
// the bottom, whatever the scope. A row's details offer the mark, or take it
// back, to whoever may edit the tab.

/** Lists longer than this open with their first PAGE rows. */
const SHOW_ALL_UP_TO = 120
const PAGE = 60

interface RestockListProps {
  data: RestockResponse
  /** The assortment matrices, when there are any. */
  matrix?: RestockMatrix
  /** Deliver the rows on screen as a CSV. */
  onExport: (rows: RestockItem[]) => void
  exporting?: boolean
  /** «Больше не закупаем» on a row: the product alone or its whole brand.
   *  Absent for whoever may not edit the tab. */
  onStop?: (item: RestockItem, wholeBrand: boolean) => void
  /** «Вернуть» on a stopped row; absent likewise. */
  onRestore?: (item: RestockItem) => void
  /** A mark is being written: its buttons wait. */
  writing?: boolean
}

// The mockup's colours: red for nothing left and gone before the batch,
// amber for time to order, slate for long gone, green for enough. A status
// is always said in words too — the tile's title, the cover's words.
const TILE_TONE: Record<RestockStatus, string> = {
  out: 'bg-red-100 text-red-800',
  urgent: 'bg-red-100 text-red-700',
  soon: 'bg-amber-100 text-amber-700',
  long_out: 'bg-slate-200 text-slate-700',
  ok: 'bg-green-100 text-green-700',
}

const WORD_TONE: Record<RestockStatus, string> = {
  out: 'text-red-800',
  urgent: 'text-red-700',
  soon: 'text-amber-700',
  long_out: 'text-slate-700',
  ok: 'text-green-700',
}

/** A column header's second line, its unit. */
const SUB: Partial<Record<RestockSortKey, string>> = {
  newc: 'restock.colSub.newc',
  qty: 'restock.colSub.pieces',
  gp: 'restock.colSub.month',
  rev: 'restock.colSub.month',
  units: 'restock.colSub.unitsMonth',
  available: 'restock.colSub.pieces',
}

export const RestockList = memo(function RestockList({
  data, matrix, onExport, exporting = false, onStop, onRestore, writing = false,
}: RestockListProps) {
  const { t } = useTranslation()
  const isPhone = useIsPhone()
  const showsProfit = data.showsProfit
  const { active, stopped } = useMemo(() => splitStopped(data.items), [data.items])
  // Each matrix counted by the products the list holds, so a chip's number is
  // the rows it opens.
  const counts = useMemo(() => matrixCounts(active, matrix), [active, matrix])
  const hasMatrix = counts.profit_core + counts.traffic > 0
  const moneyKey: RestockSortKey = showsProfit ? 'gp' : 'rev'

  // Null until somebody picks: the profit core when there is one, else all
  // goods — so a matrix that arrives after the list still opens on it.
  const [chosenScope, setScope] = useState<RestockScope | null>(null)
  const [filter, setFilter] = useState<RestockFilter>('all')
  const [sortKey, setSortKey] = useState<RestockSortKey>(moneyKey)
  const [sortDir, setSortDir] = useState<RestockSortDir>('desc')
  const [expanded, setExpanded] = useState(false)
  const [open, setOpen] = useState<ReadonlySet<number>>(new Set())

  const scope: RestockScope = chosenScope != null && (chosenScope === 'all' || counts[chosenScope] > 0)
    ? chosenScope
    : (counts.profit_core > 0 ? 'profit_core' : 'all')
  const phoneSorts: RestockSortKey[] = [
    moneyKey, ...(scope === 'traffic' ? ['newc' as const] : []), 'cover', 'qty', 'units', 'available',
  ]
  // A column that is not on screen sorts by the money instead.
  let key: RestockSortKey = sortKey
  if (key === 'newc' && scope !== 'traffic') key = moneyKey
  if (!showsProfit && (key === 'gp' || key === 'margin')) key = moneyKey
  if (isPhone && !phoneSorts.includes(key)) key = moneyKey
  const dir: RestockSortDir = key === sortKey ? sortDir : 'desc'

  const inView = useMemo(
    () => active.filter((i) => inScope(i, scope, matrix)),
    [active, scope, matrix],
  )
  const main = useMemo(() => (scope === 'all' ? inView.filter((i) => !i.seasonal) : inView), [inView, scope])
  const list = useMemo(
    () => sortItems(main.filter((i) => picked(i, filter)), key, dir, showsProfit, matrix),
    [main, filter, key, dir, showsProfit, matrix],
  )
  const seasonal = useMemo(
    () => (scope === 'all'
      ? sortItems(inView.filter((i) => i.seasonal && picked(i, filter)), key, dir, showsProfit, matrix)
      : []),
    [inView, scope, filter, key, dir, showsProfit, matrix],
  )
  const stoppedList = useMemo(
    () => sortItems(stopped, key, dir, showsProfit, matrix),
    [stopped, key, dir, showsProfit, matrix],
  )
  const reorderCount = main.filter((i) => REORDER.includes(i.status)).length
  const shown = list.length > SHOW_ALL_UP_TO && !expanded ? list.slice(0, PAGE) : list

  const toggle = (id: number) => setOpen((prev) => {
    const next = new Set(prev)
    if (next.has(id)) next.delete(id)
    else next.add(id)
    return next
  })
  const pickFilter = (f: RestockFilter) => {
    // A tile pressed again lets go of its status.
    setFilter((cur) => (cur === f && f !== 'all' && f !== 'reorder' ? 'all' : f))
    setExpanded(false)
  }
  const pickScope = (s: RestockScope) => {
    setScope(s)
    setExpanded(false)
  }
  const onSort = (column: string) => {
    const k = column as RestockSortKey
    if (k === key) {
      setSortKey(k)
      setSortDir(dir === 'asc' ? 'desc' : 'asc')
    } else {
      setSortKey(k)
      setSortDir(firstDir(k))
    }
  }

  const columns: RestockSortKey[] = [
    ...(scope === 'traffic' ? ['newc' as const] : []),
    'cover', 'qty',
    ...(showsProfit ? ['gp' as const, 'margin' as const] : []),
    'rev', 'units', 'available',
  ]
  const view: View = { key, dir, onSort, open, onToggle: toggle, data, matrix, columns, onStop, onRestore, writing }

  return (
    <ChartContainer
      title={t('restock.title')}
      height="auto"
      action={(
        <span className="flex items-center gap-3">
          <Help data={data} hasMatrix={hasMatrix} span={hasMatrix ? ruleSpan(matrix) : null}
            stops={stopped.length > 0 || onStop != null} />
          {!isPhone && (
            <Button variant="secondary" size="sm" disabled={exporting || list.length + seasonal.length === 0}
              onClick={() => onExport([...list, ...seasonal])}>
              {t('restock.csv')}
            </Button>
          )}
        </span>
      )}
    >
      {hasMatrix && (
        <div className="mb-3 flex gap-2 overflow-x-auto pb-1" role="group" aria-label={t('restock.scope.label')}>
          {MATRIX_ROLES.map((role) => counts[role] > 0 && (
            <span key={role} className="shrink-0 whitespace-nowrap">
              <FilterChip active={scope === role} tone="slate" size={isPhone ? 'md' : 'sm'} onClick={() => pickScope(role)}>
                {role === 'profit_core' ? '★ ' : '↗ '}{t(`restock.scope.${role}`)} · {formatNumber(counts[role])}
              </FilterChip>
            </span>
          ))}
          <span className="shrink-0 whitespace-nowrap">
            <FilterChip active={scope === 'all'} tone="slate" size={isPhone ? 'md' : 'sm'} onClick={() => pickScope('all')}>
              {t('restock.scope.all')}
            </FilterChip>
          </span>
        </div>
      )}

      <div role="group" aria-label={t('restock.tilesLabel')}>
        <TileGrid columns={5}>
          {STATUSES.map((s) => (
            <Tile key={s} status={s} items={main.filter((i) => i.status === s)} scope={scope}
              total={main.length} showsProfit={showsProfit} pressed={filter === s} onPress={() => pickFilter(s)} />
          ))}
        </TileGrid>
      </div>

      <div className="mt-4 mb-2 flex flex-wrap items-center justify-between gap-2">
        {/* On a phone the sort is a line of its own: beside the filter a 375–390 px
            screen leaves it ~130 px, and «по прибыли» needs 132, «по новым
            клиентам» 187. */}
        <div className="inline-flex shrink-0 gap-1 rounded-xl bg-slate-100 p-1" role="group" aria-label={t('restock.filter.label')}>
          {(['all', 'reorder'] as const).map((f) => (
            <button key={f} type="button" aria-pressed={filter === f} onClick={() => pickFilter(f)}
              className={`min-h-11 whitespace-nowrap rounded-lg px-2.5 text-sm sm:min-h-0 sm:px-4 sm:py-1.5 ${filter === f
                ? 'bg-white font-semibold text-slate-900 shadow-sm'
                : 'font-medium text-slate-600 hover:text-slate-900'}`}>
              {t(`restock.filter.${f}`)}{' '}
              <span className="text-xs font-normal tabular-nums text-slate-500">
                {formatNumber(f === 'all' ? main.length : reorderCount)}
              </span>
            </button>
          ))}
        </div>
        {isPhone && (
          <div className="w-full">
            <Select
              fullWidth
              allowEmpty={false}
              options={phoneSorts.map((k) => ({ value: k, label: t(`restock.sort.${k}`) }))}
              value={key}
              onChange={(v) => {
                if (!v) return
                setSortKey(v as RestockSortKey)
                setSortDir(firstDir(v as RestockSortKey))
              }}
              aria-label={t('restock.sort.label')}
            />
          </div>
        )}
      </div>

      {list.length === 0 ? (
        <p className="py-6 text-center text-sm text-slate-500">
          {t(filter === 'all' ? 'restock.nothingAll' : 'restock.nothing')}
        </p>
      ) : (
        <Rows items={shown} isPhone={isPhone} view={view} />
      )}
      {shown.length < list.length && (
        <div className="mt-3">
          <Button variant="secondary" fullWidth={isPhone} onClick={() => setExpanded(true)}>
            {t('restock.more', { n: formatNumber(list.length) })}
          </Button>
        </div>
      )}

      {seasonal.length > 0 && (
        <details className="mt-4 border-t border-slate-200 pt-3">
          <summary className="min-h-11 cursor-pointer text-sm font-semibold text-slate-800 sm:min-h-0">
            <Sun className="mr-1 inline h-4 w-4 align-[-2px] text-amber-600" aria-hidden />
            {t('restock.seasonal')}{' '}
            <span className="font-normal tabular-nums text-slate-500">{formatNumber(seasonal.length)}</span>
          </summary>
          <div className="mt-2">
            <Rows items={seasonal} isPhone={isPhone} view={view} />
          </div>
        </details>
      )}

      {stopped.length > 0 && (
        <details className="mt-4 border-t border-slate-200 pt-3">
          <summary className="min-h-11 cursor-pointer text-sm font-semibold text-slate-800 sm:min-h-0">
            <Ban className="mr-1 inline h-4 w-4 align-[-2px] text-slate-500" aria-hidden />
            {t('restock.stopped')}{' '}
            <span className="font-normal tabular-nums text-slate-500">{formatNumber(stopped.length)}</span>
          </summary>
          <div className="mt-2">
            <Rows items={stoppedList} isPhone={isPhone} view={view} />
          </div>
        </details>
      )}
    </ChartContainer>
  )
})

/** A status tile: how many, the money at stake a month; a press filters. */
function Tile({ status, items, scope, total, showsProfit, pressed, onPress }: {
  status: RestockStatus
  items: RestockItem[]
  scope: RestockScope
  total: number
  showsProfit: boolean
  pressed: boolean
  onPress: () => void
}) {
  const { t } = useTranslation()
  const sum = items.reduce((s, i) => s + (moneyOf(i, showsProfit) ?? 0), 0)
  const sub = status === 'ok'
    ? (scope === 'all' ? t('restock.tile.okAll') : t('restock.tile.okOf', { n: formatNumber(total) }))
    : t(status === 'long_out' ? 'restock.tile.longOut' : 'restock.tile.money', { money: moneyShort(sum) })
  return (
    <button type="button" aria-pressed={pressed} onClick={onPress}
      className={`block w-full rounded-xl p-3 text-left transition sm:px-4 ${TILE_TONE[status]} ${pressed
        ? 'shadow-sm ring-2 ring-current' : 'hover:brightness-[0.97]'}`}>
      <span className="block text-sm font-semibold">{t(`restock.status.${status}`)}</span>
      <span className="mt-0.5 block text-[26px] font-bold leading-tight tabular-nums sm:text-3xl">
        {formatNumber(items.length)}
      </span>
      <span className="mt-0.5 block text-[13px]">{sub}</span>
    </button>
  )
}

/** How long the stock lasts, in words and the status's colour. A screen
 *  reader hears the status first, which the colour alone would not say. A
 *  product no longer purchased is not to be ordered: its words stay grey. */
function Cover({ item }: { item: RestockItem }) {
  const { t } = useTranslation()
  let text: string
  if (item.status === 'out') text = t('restock.cover.none')
  else if (item.status === 'long_out') {
    text = t('restock.cover.longOut', { date: item.lastPaid ? dayMonthYear(item.lastPaid).slice(0, 5) : '—' })
  } else if (item.coverDays == null) text = t('restock.cover.notSelling')
  else if (item.coverDays < 1) text = t('restock.cover.underDay')
  else if (item.coverDays > 365) text = t('restock.cover.overYear')
  else {
    const n = Math.floor(item.coverDays)
    text = `${formatNumber(n)} ${plural(t, 'word.days', n)}`
  }
  return (
    <span className={`whitespace-nowrap font-semibold ${item.stop ? 'text-slate-600' : WORD_TONE[item.status]}`}>
      <span className="sr-only">{t(`restock.status.${item.status}`)}: </span>
      {text}
    </span>
  )
}

interface View {
  key: RestockSortKey
  dir: RestockSortDir
  onSort: (column: string) => void
  open: ReadonlySet<number>
  onToggle: (id: number) => void
  data: RestockResponse
  matrix?: RestockMatrix
  columns: RestockSortKey[]
  onStop?: (item: RestockItem, wholeBrand: boolean) => void
  onRestore?: (item: RestockItem) => void
  writing: boolean
}

/** The table on a wide screen, two-line rows on a phone. */
function Rows({ items, isPhone, view }: { items: RestockItem[]; isPhone: boolean; view: View }) {
  const { t } = useTranslation()
  const { key, dir, onSort, open, onToggle, data, matrix, columns } = view
  const stops: StopActions = { onStop: view.onStop, onRestore: view.onRestore, writing: view.writing }

  if (isPhone) {
    // The second line's figure is the one the list is sorted by; by days or
    // by the order it is the money.
    const fig: RestockSortKey = key === 'cover' || key === 'qty' || key === 'name'
      ? (data.showsProfit ? 'gp' : 'rev') : key
    return (
      <div>
        <div className="flex justify-between gap-3 border-b border-slate-200 py-1.5 text-xs text-slate-500">
          <span>{t('restock.cards.left')}</span>
          <span>{t('restock.cards.right', { figure: t(`restock.fig.${fig}`) })}</span>
        </div>
        <ul>
          {items.map((i) => {
            const isOpen = open.has(i.id)
            return (
              <li key={i.id} className="border-b border-slate-200">
                <button type="button" aria-expanded={isOpen} onClick={() => onToggle(i.id)}
                  className="block w-full py-2.5 text-left">
                  <span className="flex items-baseline justify-between gap-3">
                    <span className="min-w-0 flex-1 truncate font-medium text-slate-900">{shortName(i.name, i.brand)}</span>
                    {i.orderQty ? (
                      <span className="whitespace-nowrap font-bold tabular-nums text-slate-900">
                        {t('restock.v.pieces', { n: units(i.orderQty) })}
                      </span>
                    ) : null}
                  </span>
                  <span className="mt-0.5 flex items-baseline justify-between gap-3 text-sm">
                    <Cover item={i} />
                    <span className="whitespace-nowrap tabular-nums text-slate-500">{figure(i, fig, t, matrix)}</span>
                  </span>
                </button>
                {isOpen && <Details item={i} phone data={data} matrix={matrix} stops={stops} />}
              </li>
            )
          })}
        </ul>
      </div>
    )
  }

  return (
    <DataTable>
      <thead>
        <Tr header>
          <SortableTh pinned column="name" label={t('restock.col.name')} sortBy={key} sortDir={dir} onSort={onSort} />
          {columns.map((k) => (
            <SortableTh key={k} column={k} label={t(`restock.col.${k}`)} sub={SUB[k] ? t(SUB[k]) : undefined}
              sortBy={key} sortDir={dir} onSort={onSort} align={k === 'cover' ? 'left' : 'right'} />
          ))}
        </Tr>
      </thead>
      <tbody>
        {items.map((i) => {
          const isOpen = open.has(i.id)
          return (
            <Tr key={i.id} onClick={() => onToggle(i.id)}>
              <Td pinned valign="top">
                <button type="button" aria-expanded={isOpen}
                  onClick={(e) => { e.stopPropagation(); onToggle(i.id) }}
                  className="block w-full min-w-[12rem] max-w-[22rem] text-left">
                  <span className="block truncate font-medium text-slate-800" title={i.name ?? ''}>
                    {shortName(i.name, i.brand)}
                  </span>
                </button>
                {isOpen && <Details item={i} phone={false} data={data} matrix={matrix} stops={stops} />}
              </Td>
              {columns.map((k) => (
                <Td key={k} align={k === 'cover' ? 'left' : 'right'} tabular valign="top">{cell(i, k, t, matrix)}</Td>
              ))}
            </Tr>
          )
        })}
      </tbody>
    </DataTable>
  )
}

const dim = (text: string) => <span className="text-slate-400">{text}</span>

/** A table cell's content. */
function cell(i: RestockItem, k: RestockSortKey, t: T, matrix?: RestockMatrix) {
  switch (k) {
    case 'cover': return <Cover item={i} />
    case 'qty': return i.orderQty ? <span className="font-bold text-slate-900">{units(i.orderQty)}</span> : dim('—')
    case 'gp': return i.gpMonth == null ? dim(i.noCost ? t('restock.noCost') : '—') : money(i.gpMonth)
    case 'margin': return percent(marginOf(i), 0)
    case 'rev': return money(i.revMonth)
    case 'units': return units(i.unitsMonth)
    case 'available': return units(i.available)
    case 'newc': return units(matrix?.members[i.id]?.newCustomers ?? null)
    default: return null
  }
}

/** The second line's figure on a phone. */
function figure(i: RestockItem, k: RestockSortKey, t: T, matrix?: RestockMatrix): string {
  switch (k) {
    case 'gp': return i.gpMonth == null ? (i.noCost ? t('restock.noCost') : '—') : moneyShort(i.gpMonth)
    case 'units': return t('restock.v.pieces', { n: units(i.unitsMonth) })
    case 'available': return t('restock.v.pieces', { n: units(i.available) })
    case 'margin': return percent(marginOf(i), 0)
    case 'newc': return units(matrix?.members[i.id]?.newCustomers ?? null)
    default: return moneyShort(i.revMonth)
  }
}

/** What a row opens: the whole name and the facts the row leaves out. The
 *  matrix rule's own figures are worded apart, so they cannot pass for the
 *  columns'. */
function Details({ item, phone, data, matrix, stops }: {
  item: RestockItem
  phone: boolean
  data: RestockResponse
  matrix?: RestockMatrix
  stops: StopActions
}) {
  const { t } = useTranslation()
  const rows: [string, string][] = []
  if (item.stop) {
    const date = dayMonthYear(item.stop.since)
    rows.push([t('restock.d.stopped'), item.stop.brand
      ? t('restock.v.stoppedBrand', { date, brand: item.stop.brand })
      : t('restock.v.stopped', { date })])
  }
  if (phone) {
    rows.push([t('restock.d.available'), t('restock.v.pieces', { n: units(item.available) })])
    rows.push([t('restock.d.units'), t('restock.v.unitsMonth', { n: units(item.unitsMonth) })])
    rows.push([t('restock.d.rev'), t('restock.v.perMonth', { money: money(item.revMonth) })])
    if (data.showsProfit) {
      rows.push([t('restock.d.gp'), item.gpMonth == null
        ? t('restock.noCost') : t('restock.v.perMonth', { money: money(item.gpMonth) })])
      if (marginOf(item) != null) rows.push([t('restock.d.margin'), percent(marginOf(item), 0)])
    }
  }
  if (item.price != null) rows.push([t('restock.d.price'), money(item.price)])
  if (item.wholesaleShare) {
    rows.push([t('restock.d.wholesale'), t('restock.v.wholesale', { pct: percent(item.wholesaleShare, 0) })])
  }
  if (item.outDays90) {
    rows.push([t('restock.d.outDays'), t(item.paceWindow > data.rules.window ? 'restock.v.outDaysLong' : 'restock.v.outDays', {
      n: formatNumber(item.outDays90), window: data.rules.window,
    })])
  }
  rows.push([t('restock.d.months'), t('restock.v.months', { n: item.monthsSold12 })])
  if (item.lastPaid) rows.push([t('restock.d.lastPaid'), dayMonthYear(item.lastPaid)])
  if (item.lastIn) rows.push([t('restock.d.lastIn'), dayMonthYear(item.lastIn)])
  const member = matrix?.members[item.id]
  const of = matrix?.monthsOf
  // The rule's figures end in «по правилу матрицы», so they cannot pass for
  // the columns' (its profit is retail only, over its own months).
  const span = ruleSpan(matrix)
  const rule = span ? t('restock.m.byRuleWindow', { span }) : t('restock.m.byRule')
  const byRule = (parts: string[]) => (parts.length > 0 ? `${parts.join(', ')} — ${rule}` : t('restock.v.member'))
  if (member?.roles.includes('profit_core')) {
    const parts: string[] = []
    if (member.retailGpMonth != null) parts.push(t('restock.m.gp', { money: money(member.retailGpMonth) }))
    // Of the months it was in the catalogue, as the rule judges it: a product
    // added in September sold «3 из 3», not «3 из 6».
    const coreOf = member.coreMonthsOf ?? of
    if (member.coreMonths != null && coreOf) {
      parts.push(t('restock.m.coreMonths', { n: member.coreMonths, of: coreOf }))
    }
    rows.push([t('restock.d.core'), byRule(parts)])
  }
  if (member?.roles.includes('traffic')) {
    const parts: string[] = []
    if (member.newCustomers != null) parts.push(t('restock.m.newCustomers', { n: formatNumber(member.newCustomers) }))
    if (member.newShare != null) parts.push(t('restock.m.newShare', { pct: percent(member.newShare, 1) }))
    if (member.newMonths != null && of) parts.push(t('restock.m.newMonths', { n: member.newMonths, of }))
    rows.push([t('restock.d.traffic'), byRule(parts)])
  }
  const whole = (item.name ?? '').trim()
  // On a wide screen the panel keeps the name column's width: the whole name
  // on one line would widen the column while the row is open.
  return (
    <div className={`pb-3 text-[13px] ${phone ? '' : 'min-w-[12rem] max-w-[22rem]'}`}>
      {shortName(item.name, item.brand) !== whole && <p className="mt-1 text-slate-600">{whole}</p>}
      <dl className="mt-1.5 grid grid-cols-[max-content_1fr] gap-x-4 gap-y-0.5">
        {rows.map(([k, v]) => (
          <div key={k} className="contents">
            <dt className="text-slate-500">{k}</dt>
            <dd className="tabular-nums text-slate-800">{v}</dd>
          </div>
        ))}
      </dl>
      <StopControls item={item} phone={phone} stops={stops} />
    </div>
  )
}

interface StopActions {
  onStop?: (item: RestockItem, wholeBrand: boolean) => void
  onRestore?: (item: RestockItem) => void
  writing: boolean
}

/** «Больше не закупаем» under a purchased row, then what: the product alone
 *  or its whole brand; «Вернуть» under a stopped one. Nothing for whoever may
 *  not edit the tab. A click here never folds the row it sits in. */
function StopControls({ item, phone, stops }: { item: RestockItem; phone: boolean; stops: StopActions }) {
  const { t } = useTranslation()
  const [asking, setAsking] = useState(false)
  const { onStop, onRestore, writing } = stops
  const size = phone ? 'lg' : 'sm'
  const quiet = (run: () => void) => (e: MouseEvent) => {
    e.stopPropagation()
    run()
  }

  if (item.stop) {
    if (!onRestore) return null
    return (
      <div className="mt-2">
        <Button size={size} fullWidth={phone} disabled={writing} onClick={quiet(() => onRestore(item))}>
          {item.stop.brand ? t('restock.stop.restoreBrand', { brand: item.stop.brand }) : t('restock.stop.restore')}
        </Button>
      </div>
    )
  }
  if (!onStop) return null
  if (!asking) {
    return (
      <div className="mt-2">
        <Button size={size} fullWidth={phone} disabled={writing} onClick={quiet(() => setAsking(true))}>
          {t('restock.stop.button')}
        </Button>
      </div>
    )
  }
  const brand = item.brand?.trim()
  return (
    <div className="mt-2" role="group" aria-label={t('restock.stop.ask')}>
      <p className="mb-1.5 font-medium text-slate-700">{t('restock.stop.ask')}</p>
      <div className={`flex gap-2 ${phone ? 'flex-col' : 'flex-wrap'}`}>
        <Button size={size} fullWidth={phone} disabled={writing} onClick={quiet(() => onStop(item, false))}>
          {t('restock.stop.product')}
        </Button>
        {brand && (
          <Button size={size} fullWidth={phone} disabled={writing} onClick={quiet(() => onStop(item, true))}>
            {t('restock.stop.brand', { brand })}
          </Button>
        )}
        <Button variant="ghost" size={size} fullWidth={phone} onClick={quiet(() => setAsking(false))}>
          {t('common.cancel')}
        </Button>
      </div>
    </div>
  )
}

/** What every figure means, read once and kept under "?". */
/** The rule's months in words («1 июня – 30 ноября»), when the matrix says them. */
function ruleSpan(matrix?: RestockMatrix): string | null {
  return matrix?.window ? formatSpan(matrix.window.from, matrix.window.to, { withYear: false }) : null
}

function Help({ data, hasMatrix, span, stops }: {
  data: RestockResponse
  hasMatrix: boolean
  span: string | null
  /** Goods are stopped, or the reader may stop them: say where they go. */
  stops: boolean
}) {
  const { t } = useTranslation()
  const r = data.rules
  const lead = data.leadTime
  return (
    <HelpSheet title={t('restock.howTitle')} label={t('restock.howTitle')}>
      <ul className="list-disc space-y-1.5 pl-4 text-sm leading-relaxed text-slate-700">
        <li>{t('restock.how.reorder', { lead, soon: lead + r.safetyDays + r.reviewDays, days: r.longOutDays })}</li>
        <li>{t('restock.how.cover')}</li>
        <li>{t('restock.how.units')}</li>
        <li>{t('restock.how.pace', { window: r.window, min: r.minRateDays })}</li>
        <li>{t('restock.how.qty', { lead, target: r.targetCoverDays })}</li>
        <li>{t(data.showsProfit ? 'restock.how.profit' : 'restock.how.revenue')}</li>
        <li>{t('restock.how.longOut', { months: r.longOutMinMonths, money: money(r.longOutMinGpMonth) })}</li>
        {hasMatrix && <li>{span ? t('restock.how.matrixWindow', { span }) : t('restock.how.matrix')}</li>}
        {stops && <li>{t('restock.how.stopped')}</li>}
      </ul>
    </HelpSheet>
  )
}
