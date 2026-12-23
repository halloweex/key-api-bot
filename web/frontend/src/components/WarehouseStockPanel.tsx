import { memo, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { Card, CardContent, CardHeader, CardTitle } from './Card'
import { SegmentedControl } from './SegmentedControl'
import { StatCard } from './StatCard'
import { TileGrid } from './TileGrid'
import { Wrapper } from './Wrapper'
import { formatNumber } from '../utils/formatters'
import { shortName } from '../utils/restock'
import type { WarehouseGood, WarehouseKey, WarehouseStocksResponse } from '../types/api'

// ─── WarehouseStockPanel ─────────────────────────────────────────────────────
//
// The warehouse and the offline store apart, above «Дозаказ» (the owner's
// mockup of 2026-12-23): how much stands where, what the website is out of
// while the store has it, and what to bring to the store. Which goods and how
// many is the server's answer (`core/warehouse_stocks.py`); this only draws.

const KEYS: readonly WarehouseKey[] = ['all', 'warehouse', 'store']
/** Rows a list shows before «Показать все». */
const SHOWN = 5

export const WarehouseStockPanel = memo(function WarehouseStockPanel({ data }: { data: WarehouseStocksResponse }) {
  const { t } = useTranslation()
  const [where, setWhere] = useState<WarehouseKey>('all')
  const { units, goods } = data.totals[where]
  const days = data.rules.salesDays

  return (
    <Card>
      <CardHeader>
        <Wrapper dir="row" justify="between" align="center" wrap gap="sm">
          <CardTitle>{t('warehouses.title')}</CardTitle>
          <SegmentedControl
            options={KEYS.map((value) => ({ value, label: t(`warehouses.where.${value}`) }))}
            value={where}
            onChange={setWhere}
            ariaLabel={t('warehouses.title')}
            size="sm"
          />
        </Wrapper>
      </CardHeader>
      <CardContent>
        {data.stale && data.asOf && (
          <p className="mb-3 text-sm text-amber-700">
            {t('warehouses.stale', {
              at: new Date(data.asOf).toLocaleString('uk-UA', {
                timeZone: 'Europe/Kyiv', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit',
              }),
            })}
          </p>
        )}
        <TileGrid columns={4}>
          <StatCard label={t('warehouses.units')} value={units} formatter={formatNumber} variant="neutral" align="start" />
          <StatCard label={t('warehouses.goods')} value={goods} formatter={formatNumber} variant="neutral" align="start" />
        </TileGrid>
        <GoodsTable
          title={t('warehouses.onlineOut')}
          goods={data.onlineOut}
          columns={[
            { label: t('warehouses.where.warehouse'), of: (g) => g.warehouse },
            { label: t('warehouses.where.store'), of: (g) => g.store },
            { label: t('warehouses.soldOnline', { days }), of: (g) => g.sold },
          ]}
        />
        <GoodsTable
          title={t('warehouses.toStore')}
          goods={data.toStore}
          columns={[
            { label: t('warehouses.where.store'), of: (g) => g.store },
            { label: t('warehouses.where.warehouse'), of: (g) => g.warehouse },
            { label: t('warehouses.move'), of: (g) => g.move ?? 0, strong: true },
          ]}
        />
      </CardContent>
    </Card>
  )
})

interface Column {
  label: string
  of: (good: WarehouseGood) => number
  /** The figure the list is for. */
  strong?: boolean
}

function GoodsTable({ title, goods, columns }: { title: string; goods: WarehouseGood[]; columns: Column[] }) {
  const { t } = useTranslation()
  const [all, setAll] = useState(false)
  const shown = all ? goods : goods.slice(0, SHOWN)

  return (
    <section className="mt-5" aria-label={title}>
      <h3 className="text-sm font-semibold text-slate-900">
        {title} <span className="font-normal text-slate-500">· {goods.length}</span>
      </h3>
      {goods.length === 0 ? (
        <p className="mt-2 text-sm text-slate-500">{t('warehouses.none')}</p>
      ) : (
        <table className="mt-1 w-full table-fixed text-sm">
          <thead>
            <tr className="text-xs text-slate-500">
              <th scope="col" className="w-[38%] sm:w-[46%] py-1.5 pr-2 text-left font-normal">{t('restock.col.name')}</th>
              {columns.map((c) => (
                <th key={c.label} scope="col" className="py-1.5 pl-1 text-right align-bottom font-normal">{c.label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {shown.map((g) => (
              <tr key={g.id} className="border-t border-slate-100">
                <td className="py-2 pr-2 text-slate-900 [overflow-wrap:anywhere]" title={g.name ?? undefined}>
                  {shortName(g.name, g.brand) || `#${g.id}`}
                </td>
                {columns.map((c) => {
                  const n = c.of(g)
                  return (
                    <td key={c.label} className={`py-2 pl-1 text-right tabular-nums ${
                      n === 0 ? 'text-red-600' : 'text-slate-900'} ${c.strong ? 'font-semibold' : ''}`}>
                      {formatNumber(n)}
                    </td>
                  )
                })}
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {goods.length > SHOWN && !all && (
        <button
          type="button"
          onClick={() => setAll(true)}
          className="mt-1 min-h-[44px] text-sm font-medium text-purple-700 hover:text-purple-900
                     focus:outline-none focus-visible:ring-2 focus-visible:ring-purple-500/40 sm:min-h-0 sm:py-2"
        >
          {t('restock.more', { n: goods.length })}
        </button>
      )}
    </section>
  )
}
