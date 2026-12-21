import { memo } from 'react'
import { useTranslation } from 'react-i18next'
import { StatCard } from './StatCard'
import { TileGrid } from './TileGrid'
import {
  comparisonIndex, comparisonText, dayMonth, isIncomplete, lackOf, moneyFull, moneyShort, moneySigned,
  monthLabel, noDataText, percentOf, type FinancialView,
} from '../utils/financial'

// ─── FinancialTiles ──────────────────────────────────────────────────────────
//
// The month in four figures: revenue, cost of goods, expenses, and what is
// left. Each sits beside the month before («окт ₴1,42 млн»), with
// «· неполный» on a journal figure whose month lacks salaries; the running
// month is set beside nothing, since half a month against a whole one says
// nothing. A remainder only for a complete month: otherwise a dash and why.

interface FinancialTilesProps {
  view: FinancialView
  index: number
}

export const FinancialTiles = memo(function FinancialTiles({ view, index }: FinancialTilesProps) {
  const { t } = useTranslation()
  const fig = view.figures[index]
  const q = comparisonIndex(view, index)
  const prev = q === null ? null : view.figures[q]
  const prevLabel = q === null ? '' : monthLabel(view.months, q, view.data.partial_month, t)
  const partial = index === view.partialIndex
  const { freshness } = view.data
  const c = fig.completeness

  const beside = (value: number | null | undefined, journal = false) =>
    prev ? comparisonText(prevLabel, value ?? null, moneyShort, journal && isIncomplete(prev), t) : undefined
  const missing = (value: number | null, sources: Parameters<typeof lackOf>[1]) =>
    value === null ? noDataText(lackOf(fig, sources)?.since, t) : undefined

  const remainderBeside = !prev ? undefined
    : prev.completeness.ok ? `${prevLabel}\u00a0${moneyShort(prev.remainder)}`
    : `${prevLabel}\u00a0${t(isIncomplete(prev) ? 'financial.incomplete' : 'financial.noData')}`

  return (
    <section aria-label={t('financial.tilesLabel')}>
      <TileGrid columns={4}>
        <StatCard
          label={t('financial.tile.revenue')}
          value={fig.revenue}
          missingText={missing(fig.revenue, ['revenue'])}
          formatter={moneyFull}
          shortFormatter={moneyShort}
          variant="neutral"
          align="start"
          subtitle={partial
            ? freshness.revenue ? t('financial.to', { date: dayMonth(freshness.revenue) }) : undefined
            : beside(prev?.revenue)}
        />
        <StatCard
          label={t('financial.tile.cogs')}
          value={fig.cogs}
          missingText={missing(fig.cogs, ['cogs'])}
          formatter={moneyFull}
          shortFormatter={moneyShort}
          variant="neutral"
          align="start"
          subtitle={fig.cogs !== null && fig.revenue !== null
            ? t('financial.tile.ofRevenue', { pct: percentOf(fig.cogs, fig.revenue) })
            : undefined}
          detail={beside(prev?.cogs)}
        />
        <StatCard
          label={t('financial.tile.expenses')}
          value={fig.expenses}
          missingText={missing(fig.expenses, ['cogs', 'journal', 'stock'])}
          formatter={moneyFull}
          shortFormatter={moneyShort}
          variant="neutral"
          align="start"
          subtitle={fig.expenses === null ? undefined
            : partial
              ? freshness.journal ? t('financial.journalTo', { date: dayMonth(freshness.journal) }) : undefined
              : isIncomplete(fig) ? t('financial.tile.incompleteFigures') : undefined}
          subtitleTone={!partial && isIncomplete(fig) ? 'warn' : 'muted'}
          detail={beside(prev?.expenses, true)}
        />
        {c.ok ? (
          <StatCard
            label={t('financial.tile.remainder')}
            value={fig.remainder}
            formatter={moneyFull}
            shortFormatter={moneyShort}
            variant="neutral"
          align="start"
            subtitle={t('financial.tile.afterTaxes', { value: moneySigned(fig.afterTaxes) })}
            detail={remainderBeside}
          />
        ) : (
          <StatCard
            label={t('financial.tile.remainder')}
            value={null}
            formatter={moneyFull}
            variant="neutral"
          align="start"
            subtitle={t(`financial.why.${c.why}`)}
            subtitleTone="warn"
          />
        )}
      </TileGrid>
    </section>
  )
})
