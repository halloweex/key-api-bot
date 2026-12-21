import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { CircleAlert } from 'lucide-react'
import { FinancialCard } from './FinancialCard'
import { KeyValueRow } from './KeyValueRow'
import { WarningNotice } from './WarningNotice'
import {
  blockAside, comparisonIndex, comparisonText, dayMonth, isIncomplete, lackOf, moneyShort, moneySigned,
  monthLabel, noDataText, percent, type FinancialView,
} from '../utils/financial'

// ─── FinancialStockCard ──────────────────────────────────────────────────────
//
// The goods side of the month: what came in, what went out at cost, what was
// written off, and what is left on the shelves. Arrivals without a document
// price are valued at today's purchase price, and the share of them that is
// an estimate is said under the figure. Payments to suppliers come from the
// journal and are shown here, not among the expenses: buying stock is not
// spending it.

interface FinancialStockCardProps {
  view: FinancialView
  index: number
}

export const FinancialStockCard = memo(function FinancialStockCard({ view, index }: FinancialStockCardProps) {
  const { t } = useTranslation()
  const fig = view.figures[index]
  const partial = index === view.partialIndex
  const { freshness } = view.data
  const aside = blockAside(view.health.stock, fig.stockHit, partial, freshness.stock, t)

  if (fig.stockHit) {
    return (
      <FinancialCard title={t('financial.stock.title')}>
        <WarningNotice icon={CircleAlert} text={noDataText(lackOf(fig, ['stock'])?.since, t)} />
      </FinancialCard>
    )
  }

  const stock = fig.raw?.stock
  const q = comparisonIndex(view, index)
  const prev = q === null ? null : view.figures[q]
  const before = prev?.raw?.stock
  const prevLabel = q === null ? '' : monthLabel(view.months, q, view.data.partial_month, t)
  const beside = (value: number | null | undefined, journal = false) =>
    prev ? comparisonText(prevLabel, value ?? null, moneyShort, journal && isIncomplete(prev), t) : undefined
  const figure = (value: number | null | undefined) =>
    value == null ? { value: t('financial.noData'), tone: 'warn' as const } : { value: moneyShort(value) }

  const arrived = stock?.arrived ?? null
  const share = stock?.arrived_estimated_share
  const onHand = stock?.on_hand_end ?? null
  const change = stock?.on_hand_change
  const paid = fig.journalHit ? null : stock?.paid_to_suppliers ?? null

  return (
    <FinancialCard title={t('financial.stock.title')} aside={aside}>
      <KeyValueRow
        label={t('financial.stock.arrived')}
        hint={arrived && share != null ? t('financial.stock.estimate', { pct: percent(share) }) : undefined}
        {...figure(arrived)}
        note={beside(before?.arrived)}
        divider={false}
      />
      <KeyValueRow
        label={t('financial.stock.sold')}
        {...figure(stock?.sold)}
        note={beside(before?.sold)}
      />
      <KeyValueRow
        label={t('financial.stock.writtenOff')}
        {...figure(stock?.written_off)}
        note={beside(before?.written_off)}
      />
      {onHand !== null && (
        <KeyValueRow
          label={partial && freshness.stock
            ? t('financial.stock.onHandAt', { date: dayMonth(freshness.stock) })
            : t('financial.stock.onHandEnd')}
          value={moneyShort(onHand)}
          note={change != null ? t('financial.stock.change', { value: moneySigned(change) }) : undefined}
        />
      )}
      {paid !== null && paid > 0 && (
        <KeyValueRow
          label={t('financial.stock.paidSuppliers')}
          hint={t('financial.stock.byJournal')}
          value={moneyShort(paid)}
          note={beside(before?.paid_to_suppliers, true)}
        />
      )}
    </FinancialCard>
  )
})
